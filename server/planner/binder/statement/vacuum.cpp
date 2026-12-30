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

#include "server/parser/statement/vacuum.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/transactions.hpp"
#include "server/parser/statement/checkpoint.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/progress/registry.hpp"
#include "server/storage/store.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;
using sdb::pg::ProgressMetrics;
using VacuumPhase = sdb::pg::progress_phase::Vacuum;

namespace {

constexpr std::string_view kVacuum = "VACUUM";

struct Maintenance {
  std::vector<Oid> stores;
  std::vector<std::string> warnings;
  Oid relation = 0;
  VacuumMaintenance action = VacuumMaintenance::NONE;
};

std::string_view VerbOf(const VacuumOptions& options) noexcept {
  switch (options.maintenance) {
    case VacuumMaintenance::COMPACT:
      return "compact";
    case VacuumMaintenance::FLUSH:
      return "flush";
    case VacuumMaintenance::PACK:
      return "pack";
    case VacuumMaintenance::NONE:
      break;
  }
  return options.vacuum ? "vacuum" : "analyze";
}

bool MayMaintain(const Binder& binder, const Object& relation, Oid place) {
  const auto& view = binder.View();
  const auto& role = binder.CheckAs();
  return Check(view, role, relation, AclMode::Maintain) ||
         (place != 0 && Check(view, role, view.Get(place), AclMode::Own));
}

void CheckArguments(const VacuumInfo& info) {
  const auto scope = info.options.scope;
  const auto option = VacuumMaintenanceOption(info.options.maintenance, scope);
  const bool everything = scope == VacuumScope::ALL;
  if (info.targets.empty() != everything) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("VACUUM (", option,
                            everything ? ") does not take an argument"
                                       : ") requires an object name"));
  }
  const auto expects = [&](std::string_view what) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("VACUUM (", absl::AsciiStrToUpper(option), ") expects ", what));
  };
  for (const auto& [name, columns] : info.targets) {
    if (scope == VacuumScope::DATABASE && name.IsQualified()) {
      expects("a single database name");
    }
    if (scope == VacuumScope::SCHEMA && !name.place.empty()) {
      expects("[<database>.]<schema>");
    }
  }
}

class StoresToMaintain final {
 public:
  StoresToMaintain(Binder& binder, const VacuumInfo& info)
    : _binder{binder},
      _view{binder.View()},
      _options{info.options},
      _observer{_view, binder.CheckAs()},
      _result{.action = info.options.maintenance} {
    if (_options.scope == VacuumScope::ALL) {
      AddEverything();
    }
    for (const auto& target : info.targets) {
      AddTarget(target.name);
    }
  }

  Maintenance Take() && { return std::move(_result); }

 private:
  [[noreturn]] void RefuseServer(const Object& server) const {
    sdb::catalog::ThrowRemoteCannot(
      server,
      absl::StrCat(
        "run VACUUM (",
        VacuumMaintenanceOption(_options.maintenance, _options.scope), ")"));
  }

  const Object& Target(ObjectType type, const QualifiedName& name) const {
    const ObjectName written{name};
    const auto found = FindTarget(_binder, {.type = type, .name = written});
    if (found.server) {
      RefuseServer(*found.server);
    }
    return *found.object;
  }

  void AddTarget(const QualifiedName& name) {
    switch (_options.scope) {
      case VacuumScope::TABLE: {
        const auto& table = Target(ObjectType::Table, name);
        if (_result.relation == 0) {
          _result.relation = table.header.oid;
        }
        AddRelation(table);
        break;
      }
      case VacuumScope::INDEX:
        AddIndex(Target(ObjectType::Index, name), name.name);
        break;
      case VacuumScope::SCHEMA:
        AddSchema(Target(ObjectType::Schema,
                         QualifiedName::SchemaFromParts(name.Parts()))
                    .header.oid);
        break;
      case VacuumScope::DATABASE:
        AddPlace(_binder.GetLookup().Get(NameSet::Places, Asked{.name = name}),
                 true);
        break;
      case VacuumScope::ALL:
        break;
    }
  }

  bool TakesPart(const Object& object, std::string_view name) {
    if (MayMaintain(_binder, object, _view.PlaceOf(object))) {
      return true;
    }
    _result.warnings.push_back(absl::StrCat("permission denied to ",
                                            VerbOf(_options), " \"", name,
                                            "\", skipping it"));
    return false;
  }

  void AddRelation(const Object& relation) {
    const auto oid = relation.header.oid;
    const auto& name = relation.header.name;
    if (_options.maintenance == VacuumMaintenance::PACK &&
        !sdb::catalog::IsSession(oid)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("\"", name, "\" is not an in-memory table"),
        ERR_DETAIL("VACUUM (PACK_TABLE) applies to temporary tables."));
    }
    auto& stores = _result.stores;
    const auto before = stores.size();
    if (relation.header.kind == Kind::Table) {
      stores.push_back(oid);
    } else {
      _view.VersionOf(oid).ForEachIndex(
        oid, [&](const Object& index) { stores.push_back(index.header.oid); });
    }
    if (stores.size() != before && !TakesPart(relation, name)) {
      stores.resize(before);
    }
  }

  void AddIndex(const Object& holder, std::string_view name) {
    if (!TakesPart(holder, name)) {
      return;
    }
    const auto& relation = holder.header.kind == Kind::Index
                             ? _view.Get(holder.header.parent)
                             : holder;
    _result.stores.push_back(relation.header.kind == Kind::Table
                               ? relation.header.oid
                               : holder.header.oid);
  }

  void AddSchema(Oid schema) {
    _view.ForEachIn(schema, NameSet::Relations,
                    [&](std::string_view, const ObjectPtr& relation) {
                      const auto kind = relation->header.kind;
                      if ((kind == Kind::Table || kind == Kind::View) &&
                          _observer.Sees(*relation)) {
                        AddRelation(*relation);
                      }
                    });
  }

  void AddPlace(const Object& place, bool named) {
    if (place.header.kind == Kind::Database) {
      _view.ForEachIn(place.header.oid, NameSet::Schemas,
                      [&](std::string_view, const ObjectPtr& schema) {
                        AddSchema(schema->header.oid);
                      });
    } else if (named) {
      RefuseServer(place);
    }
  }

  void AddEverything() {
    _view.Stored().ForEachIn(0, NameSet::Places,
                             [&](std::string_view, const ObjectPtr& place) {
                               AddPlace(*place, false);
                             });
  }

  Binder& _binder;
  const sdb::catalog::CatalogView& _view;
  const VacuumOptions& _options;
  sdb::catalog::Observer _observer;
  Maintenance _result;
};

void Maintain(ClientContext& context, sdb::search::Store& store,
              std::string_view name, VacuumMaintenance action) {
  switch (action) {
    case VacuumMaintenance::FLUSH:
      store.Settle();
      break;
    case VacuumMaintenance::PACK:
      store.Pack();
      break;
    case VacuumMaintenance::COMPACT:
      if (const auto status = store.VacuumCompact(
            context,
            Settings::Get<"sdb_compact_target_segments", uint32_t>(context));
          !status.ok()) {
        context.InterruptCheck();
        THROW_SQL_ERROR(
          ERR_CODE(absl::IsResourceExhausted(status) ? ERRCODE_OUT_OF_MEMORY
                                                     : ERRCODE_INTERNAL_ERROR),
          ERR_MSG("failed to compact \"", name, "\": ", status.message()));
      }
      break;
    case VacuumMaintenance::NONE:
      break;
  }
}

void AddWarnings(sdb::ConnectionContext& connection,
                 std::span<const std::string> warnings) {
  for (const auto& warning : warnings) {
    connection.AddNotice(
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_WARNING), ERR_MSG(warning)));
  }
}

BoundStatement BindMaintenance(Binder& binder, Maintenance work) {
  return BindRun(
    binder, kVacuum, [work = std::move(work)](ClientContext& context) {
      auto& connection = sdb::ConnectionContext::Get(context);
      connection.PreventInTransactionBlock("VACUUM");
      AddWarnings(connection, work.warnings);
      auto& progress = connection.Progress();
      progress.SetCommand(sdb::pg::ProgressCommand::Vacuum);
      progress.SetPhase(VacuumPhase::Initializing);
      ProgressMetrics::Set(progress.relid, work.relation);
      ProgressMetrics::Set(progress.items_total, std::ssize(work.stores));
      progress.SetPhase(VacuumPhase::VacuumingIndexes);
      for (const auto oid : work.stores) {
        context.InterruptCheck();
        const auto& object =
          sdb::ConnectionContext::Get(context).View().Get(oid);
        auto& store = object.RunningAs<sdb::search::Store>();
        Maintain(context, store, object.header.name, work.action);
        ProgressMetrics::Add(progress.items_processed, 1);
        store.AwaitStorage();
        SDB_WAIT_ON_FAILURE("pause_vacuum_mid_walk");
      }
    });
}

void CheckColumns(const Object& table, const std::vector<Identifier>& columns) {
  irs::containers::FlatHashSet<std::string_view> seen;
  for (const std::string_view name : columns) {
    sdb::catalog::RequireColumn(table, name);
    if (!seen.insert(name).second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("column \"", name, "\" of relation \"",
                              table.header.name, "\" appears more than once"));
    }
  }
}

std::string CheckTarget(Binder& binder, const VacuumOptions& options,
                        const VacuumTarget& target) {
  const auto found = binder.GetLookup().GetRelation(Asked{.name = target.name});
  if (std::holds_alternative<sdb::catalog::RemoteRelation>(found)) {
    return {};
  }
  const auto* local = std::get_if<sdb::catalog::LocalRelation>(&found);
  const auto* system = std::get_if<sdb::catalog::SystemRelation>(&found);
  const auto& relation = local ? *local->object : *system->object;
  const auto* table = system ? sdb::pg::SystemTableOf(relation) : nullptr;
  const auto* sql = table ? &table->Sql() : nullptr;
  const bool is_table =
    system ? sql && sql->relkind == 'r'
           : relation.header.kind == Kind::Table && local->part == 0;
  const auto verb = VerbOf(options);
  if (!is_table) {
    return absl::StrCat("skipping \"", target.name.name, "\" --- cannot ", verb,
                        " non-tables or special system tables");
  }
  const auto place = local         ? binder.View().PlaceOf(relation)
                     : sql->shared ? 0
                                   : system->place;
  if (!MayMaintain(binder, relation, place)) {
    return absl::StrCat("permission denied to ", verb, " \"",
                        relation.header.name, "\", skipping it");
  }
  if (local) {
    CheckColumns(relation, target.columns);
  }
  return {};
}

}  // namespace

BoundStatement Binder::Bind(VacuumStatement& statement) {
  const auto& info = statement.info;
  if (info.options.maintenance != VacuumMaintenance::NONE) {
    CheckArguments(info);
    return BindMaintenance(*this, StoresToMaintain{*this, info}.Take());
  }
  std::vector<std::string> warnings;
  for (const auto& target : info.targets) {
    if (auto warning = CheckTarget(*this, info.options, target);
        !warning.empty()) {
      warnings.push_back(std::move(warning));
    }
  }
  return BindRun(*this, info.options.vacuum ? kVacuum : "ANALYZE",
                 [warnings = std::move(warnings),
                  vacuum = info.options.vacuum](ClientContext& context) {
                   auto& connection = sdb::ConnectionContext::Get(context);
                   if (vacuum) {
                     connection.PreventInTransactionBlock(kVacuum);
                   }
                   AddWarnings(connection, warnings);
                 });
}

BoundStatement Binder::Bind(CheckpointStatement& statement) {
  Check(CheckAs(), sdb::catalog::StatementRule::Checkpoint).Require();
  auto database = sdb::ConnectionContext::Get(context).Session().Place();
  if (!statement.database.empty()) {
    const ObjectName name{QualifiedName{statement.database}};
    database = FindTarget(*this, {.type = ObjectType::Database, .name = name})
                 .object->header.oid;
  }
  return BindRun(*this, "CHECKPOINT", [database](ClientContext& context) {
    const auto status = sdb::catalog::Transactions::Get().TruncateLog(&context);
    if (!status.ok()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Checkpoint failed for database \"",
          sdb::ConnectionContext::Get(context).View().Get(database).header.name,
          "\": ", status.message()));
    }
  });
}

}  // namespace duckdb
