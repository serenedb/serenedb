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

#include "server/remote/iceberg/catalog/session.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <array>
#include <tuple>
#include <utility>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/url.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/transaction.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create_schema.hpp"
#include "server/parser/info/create_view.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/drop.hpp"
#include "server/parser/statement/truncate.hpp"
#include "server/remote/iceberg/catalog/commit.hpp"
#include "server/remote/iceberg/catalog/keys.hpp"
#include "server/remote/iceberg/catalog/layout.hpp"
#include "server/remote/iceberg/catalog/names.hpp"
#include "server/remote/iceberg/catalog/statement.hpp"
#include "server/remote/iceberg/catalog/writer.hpp"
#include "server/remote/iceberg/file_scan.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/remote/iceberg/rest/create_namespace_request.hpp"
#include "server/remote/iceberg/rest/rename_table_request.hpp"
#include "server/remote/iceberg/rest/update_namespace_properties_request.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

using catalog::NameSet;
using catalog::RemoteCall;
using catalog::RemoteKeys;
using catalog::RemoteKind;
using catalog::RemoteObject;
using catalog::RemotePath;
using duckdb::ObjectType;
using irs::http::Method;

constexpr size_t kLoadedAtOnce = 8;

struct OwnFiles {
  explicit OwnFiles(duckdb::ClientContext& context) : guard{context, scope} {}

  const ConnectionContext::AccessScope scope{
    .catalog = true,
    .during_execution = true,
  };
  const ConnectionContext::AccessScopeGuard guard;
};

[[noreturn]] void ThrowNotAtomic(std::string_view changes) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Iceberg REST Catalog cannot commit ", changes));
}

[[noreturn]] void ThrowMixed() {
  ThrowNotAtomic(
    "this transaction atomically because it mixes table updates with "
    "rename/drop requests");
}

[[noreturn]] void ThrowDroppedHere(const RemoteCall& call,
                                   std::string_view noun,
                                   std::string_view name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Cannot create ", noun, " deleted within a transaction: ",
            call.server.header.name, ".", name));
}

const RemoteObject& TableToChange(RemoteCall& call, const RemotePath& path) {
  const auto& object = catalog::GetRemote(call.session, call.server, path);
  if (object->kind != RemoteKind::Table) {
    catalog::ThrowRemoteCannot(call.server, "change views");
  }
  return *object;
}

const RemoteKeys* FindLike(const std::vector<RemoteKeys>& known,
                           const duckdb::KeyValueSecret& seen) {
  const auto it = absl::c_find_if(known, [&](const RemoteKeys& keys) {
    return keys->GetType() == seen.GetType() &&
           keys->GetScope() == seen.GetScope();
  });
  return it == known.end() ? nullptr : &*it;
}

auto At(const RemotePath& path) {
  return [&](const auto& known) { return known.path == path; };
}

api::TableIdentifier IdentifierOf(const RemotePath& path) {
  api::TableIdentifier identifier;
  identifier._namespace.value = absl::StrSplit(path.front(), '.');
  identifier.name = path.back();
  return identifier;
}

}  // namespace

void IcebergSession::List(RemoteCall& call, const RemotePath& parent,
                          std::string_view like, Found found) {
  const ConnectionContext::AccessScope scope{.catalog = true};
  const ConnectionContext::AccessScopeGuard guard{call.session, scope};
  if (!parent.empty()) {
    ListSchema(call, parent.front(), like, found);
    return;
  }
  std::vector<std::string> created;
  std::vector<std::string> dropped;
  {
    absl::MutexLock lock{&_mutex};
    created = _created_schemas;
    dropped = _dropped_schemas;
  }
  const auto add = [&](std::string schema) {
    found({.path = {std::move(schema)}, .kind = RemoteKind::Namespace});
  };
  _rest.Schemas(call, {}, [&](std::string schema) {
    if (!absl::c_linear_search(dropped, schema)) {
      add(std::move(schema));
    }
  });
  absl::c_for_each(created, add);
}

void IcebergSession::ListSchema(RemoteCall& call, std::string_view schema,
                                std::string_view like, Found found) {
  std::vector<RemoteObject> own;
  {
    absl::MutexLock lock{&_mutex};
    std::vector<const RemotePath*> paths;
    for (const auto& changed : _changes) {
      paths.push_back(&changed.change->Path());
    }
    if (_moved && !_moved->to.empty()) {
      paths.push_back(&_moved->to);
    }
    for (const auto& view : _created_views) {
      paths.push_back(&view.path);
    }
    for (const auto* path : paths) {
      if (path->front() == schema) {
        own.push_back(*OwnRelation(*path, nullptr));
      }
    }
  }
  for (auto& object : own) {
    found(std::move(object));
  }
  if (KnowsSchema(schema).value_or(false)) {
    return;
  }
  const auto is_own = [&](const RemotePath& path) {
    absl::MutexLock lock{&_mutex};
    return FindChange(path) != _changes.end() || Hides(path);
  };
  const auto is_described = [&](const RemotePath& path) {
    auto& state = State();
    absl::MutexLock lock{&state.mutex};
    return state.seen.contains(
      catalog::RemoteNameView{.set = NameSet::Relations, .path = path});
  };
  const bool describes = _rest.Settings().describes_when_listing;
  std::vector<RemotePath> tables;
  const auto list = [&](std::string_view names, RemoteKind kind) {
    _rest.Names(call, schema, names, [&](std::string name) {
      if (!like.empty() && !absl::EqualsIgnoreCase(name, like)) {
        return;
      }
      RemotePath path{std::string{schema}, std::move(name)};
      if (is_own(path)) {
        return;
      }
      if (describes && kind == RemoteKind::Table && !is_described(path)) {
        tables.push_back(std::move(path));
      } else {
        found({.path = std::move(path), .kind = kind, .named_only = true});
      }
    });
  };
  list("tables", RemoteKind::Table);
  if (_rest.Can(IcebergCan::ListViews)) {
    list("views", RemoteKind::View);
  }
  DescribeAll(call, tables, found);
}

void IcebergSession::DescribeAll(RemoteCall& call,
                                 std::span<const RemotePath> tables,
                                 Found found) {
  struct Loaded {
    std::optional<RemoteObject> object;
    std::string failure;
  };
  const auto workers = irs::QueryWorkers(call.session);
  while (!tables.empty()) {
    const auto some = tables.first(std::min(tables.size(), kLoadedAtOnce));
    std::array<Loaded, kLoadedAtOnce> loaded;
    irs::ParallelFor(workers, some.size(), [&](size_t i) {
      try {
        loaded[i].object = DescribeRelation(call, some[i], nullptr);
      } catch (const irs::SqlError& error) {
        call.session.InterruptCheck();
        loaded[i].object = RemoteObject{.path = some[i], .named_only = true};
        loaded[i].failure = error.Message();
      }
    });
    for (auto& [object, failure] : loaded) {
      if (!failure.empty()) {
        call.session.WarnUser(absl::StrCat(
          "Could not resolve the columns of Iceberg table '",
          absl::StrJoin(object->path, "."), "' while listing: ", failure));
      }
      if (object) {
        found(std::move(*object));
      }
    }
    tables = tables.subspan(some.size());
  }
}

std::optional<RemoteObject> IcebergSession::Describe(
  RemoteCall& call, NameSet set, const RemotePath& path,
  const duckdb::BoundAtClause* at) {
  const ConnectionContext::AccessScope scope{.catalog = true};
  const ConnectionContext::AccessScopeGuard guard{call.session, scope};
  if (set == NameSet::Relations) {
    return DescribeRelation(call, path, at);
  }
  if (set != NameSet::Schemas || !HasSchema(call, path.front())) {
    return std::nullopt;
  }
  return RemoteObject{.path = path, .kind = RemoteKind::Namespace};
}

std::optional<bool> IcebergSession::KnowsSchema(std::string_view schema) const {
  absl::MutexLock lock{&_mutex};
  if (absl::c_linear_search(_created_schemas, schema)) {
    return true;
  }
  if (absl::c_linear_search(_dropped_schemas, schema)) {
    return false;
  }
  return std::nullopt;
}

bool IcebergSession::HasSchema(RemoteCall& call, std::string_view schema) {
  const auto known = KnowsSchema(schema);
  return known ? *known : _rest.HasSchema(call, schema);
}

std::optional<RemoteObject> IcebergSession::OwnRelation(
  const RemotePath& path, const duckdb::BoundAtClause* at) const {
  if (const auto it = FindChange(path); it != _changes.end()) {
    return DescribeTable(path, CopyOf(*it->table), at);
  }
  if (_moved && _moved->to == path) {
    return DescribeTable(path, CopyOf(*_moved->table), at);
  }
  const auto view = absl::c_find_if(_created_views, At(path));
  if (view == _created_views.end()) {
    return std::nullopt;
  }
  return RemoteObject{
    .path = view->path,
    .columns = view->columns,
    .text = view->text,
    .kind = RemoteKind::View,
  };
}

bool IcebergSession::Hides(const RemotePath& path) const noexcept {
  return (_moved && _moved->from == path) ||
         absl::c_linear_search(_dropped_views, path) ||
         absl::c_linear_search(_created_schemas, path.front());
}

std::optional<RemoteObject> IcebergSession::DescribeRelation(
  RemoteCall& call, const RemotePath& path, const duckdb::BoundAtClause* at) {
  {
    absl::MutexLock lock{&_mutex};
    if (auto own = OwnRelation(path, at)) {
      return own;
    }
    if (Hides(path)) {
      return std::nullopt;
    }
  }
  if (auto table = LoadTable(call, path)) {
    if (const auto* file =
          FileAtStart(call.session, *table->metadata, path.back())) {
      AskKeys(call, path, *table);
      table->metadata = ReadMetadata(call.session, *file, "");
    }
    return DescribeTable(path, std::move(table), at);
  }
  if (const auto view = _rest.View(call, path)) {
    return DescribeView(path, *view, call.server.header.name);
  }
  return std::nullopt;
}

std::unique_ptr<IcebergTable> IcebergSession::LoadTable(
  RemoteCall& call, const RemotePath& path) {
  auto loaded = _rest.Table(call, path);
  if (!loaded) {
    return nullptr;
  }
  auto table = ReadTable(*loaded);
  if (!_rest.Settings().use_metadata_location || !loaded->metadata_location) {
    return table;
  }
  AskKeys(call, path, *table);
  try {
    table->metadata =
      ReadMetadata(call.session, *loaded->metadata_location, "none");
  } catch (const irs::SqlError& error) {
    call.session.InterruptCheck();
    DUCKDB_LOG(call.session, duckdb::IcebergLogType,
               "Could not load table metadata from metadata-location '%s': %s "
               "- falling back to the metadata embedded in the catalog "
               "response",
               *loaded->metadata_location, error.Message());
  }
  return table;
}

RemoteObject IcebergSession::Planned(RemoteCall& call,
                                     const duckdb::SQLStatement& create,
                                     const RemotePath& target) {
  auto table = std::make_unique<IcebergTable>();
  table->metadata =
    DraftTable(call.session,
               irs::utils::downCast<duckdb::CreateTableInfo>(
                 *irs::utils::downCast<duckdb::CreateStatement>(create).info));
  return DescribeTable(target, std::move(table), nullptr);
}

duckdb::TableFunction IcebergSession::Files(
  RemoteCall& call, const std::shared_ptr<const RemoteObject>& object,
  const duckdb::BoundAtClause* at,
  std::unique_ptr<duckdb::FunctionData>& bind_data) {
  duckdb::IcebergOptions options;
  options.snapshot_lookup = duckdb::IcebergSnapshotLookup::FromAtClause(at);
  duckdb::IcebergFileScan scan{
    call.session,
    kIcebergScan,
    kIcebergScan,
    duckdb::Value{object->location},
    ScanInfoOf({.server = &call.server, .object = object}, options),
    duckdb::IcebergMultiFileReader::CreateInstance};
  bind_data = std::move(scan.bind_data);
  auto function = *scan.function.GetDefinition();
  function.function_info = std::move(scan.function.function_info);
  return function;
}

std::unique_ptr<catalog::FileLayout> IcebergSession::Layout(
  RemoteCall& call, const RemoteObject& object,
  const catalog::WriteRequest& request) {
  CheckWrite(object, request);
  OpenChange(object.path);
  return LayoutOf(
    call.session, *TableOf(object).metadata,
    request.kind == catalog::WriteKind::Update && object.row_ids_written != 0);
}

std::unique_ptr<catalog::RemoteSink> IcebergSession::Write(
  RemoteCall& call, const RemoteObject& object,
  const catalog::WriteRequest& request) {
  if (request.kind == catalog::WriteKind::Delete) {
    CheckWrite(object, request);
  }
  OpenChange(object.path);
  return WriteIceberg(call.session, *this, object, request);
}

void IcebergSession::RequireOnly(bool staged) const {
  if (_moved) {
    ThrowMixed();
  }
  if (!_changes.empty() &&
      (staged || !CommitsMany(_rest) ||
       absl::c_any_of(_changes, [](const Changed& changed) {
         return changed.change->IsStaged();
       }))) {
    ThrowNotAtomic(
      "this transaction atomically because it would require multiple table "
      "commit requests without atomic multi-table commit support");
  }
}

IcebergChange* IcebergSession::OpenChange(const RemotePath& path) const {
  absl::MutexLock lock{&_mutex};
  const auto it = FindChange(path);
  if (it == _changes.end()) {
    RequireOnly(false);
    return nullptr;
  }
  return it->change.get();
}

void IcebergSession::ChangeTable(RemoteCall& call, const RemoteObject& table,
                                 absl::FunctionRef<void(IcebergChange&)> edit) {
  catalog::RequireWritable(*this);
  AskKeys(call, table.path, TableOf(table));
  absl::MutexLock changing{&_changing};
  auto* change = OpenChange(table.path);
  std::unique_ptr<IcebergChange> first;
  if (!change) {
    first = std::make_unique<IcebergChange>(table.path, CopyOf(TableOf(table)));
    change = first.get();
  }
  edit(*change);
  if (change->Steps().empty()) {
    return;
  }
  auto changed = CopyOf(change->Table());
  {
    absl::MutexLock lock{&_mutex};
    if (first) {
      _changes.emplace_back(std::move(first), std::move(changed));
    } else {
      _changes[FindChange(table.path) - _changes.begin()].table =
        std::move(changed);
    }
  }
  catalog::RemoteChanged(*this, table.path);
}

IcebergProperties IcebergSession::PropertiesOf(RemoteCall& call,
                                               std::string_view schema) {
  auto properties = KnowsSchema(schema).value_or(false)
                      ? IcebergProperties{}
                      : _rest.PropertiesOf(call, schema);
  absl::MutexLock lock{&_mutex};
  const auto changed = absl::c_find_if(
    _changed_schemas, [&](const auto& known) { return known.name == schema; });
  if (changed != _changed_schemas.end()) {
    for (const auto& name : changed->removals) {
      properties.erase(name);
    }
    for (const auto& [name, value] : changed->updates) {
      properties.insert_or_assign(name, value);
    }
  }
  return properties;
}

size_t IcebergSession::ChangeProperties(RemoteCall& call,
                                        std::string_view schema,
                                        const IcebergProperties& updates,
                                        std::span<const std::string> removals) {
  catalog::RequireWritable(*this);
  if (!_rest.Can(IcebergCan::ChangeSchema)) {
    catalog::ThrowRemoteCannot(call.server, "change properties of schemas");
  }
  {
    absl::MutexLock lock{&_mutex};
    auto it = absl::c_find_if(_changed_schemas, [&](const auto& known) {
      return known.name == schema;
    });
    if (it == _changed_schemas.end()) {
      it = _changed_schemas.insert(it, {.name = std::string{schema}});
    }
    for (const auto& [name, value] : updates) {
      std::erase(it->removals, name);
      it->updates.insert_or_assign(name, value);
    }
    for (const auto& name : removals) {
      it->updates.erase(name);
      if (!absl::c_linear_search(it->removals, name)) {
        it->removals.push_back(name);
      }
    }
  }
  return PropertiesOf(call, schema).size();
}

void IcebergSession::Change(RemoteCall& call,
                            const duckdb::SQLStatement& statement,
                            const RemotePath& target) {
  switch (statement.type) {
    case duckdb::StatementType::CREATE_STATEMENT: {
      absl::MutexLock changing{&_changing};
      Create(call,
             *irs::utils::downCast<duckdb::CreateStatement>(statement).info,
             target);
      return;
    }
    case duckdb::StatementType::ALTER_STATEMENT:
      Alter(call, *irs::utils::downCast<duckdb::AlterStatement>(statement).info,
            target);
      return;
    case duckdb::StatementType::DROP_STATEMENT: {
      absl::MutexLock changing{&_changing};
      Drop(call, irs::utils::downCast<duckdb::DropStatement>(statement).info,
           target);
      return;
    }
    case duckdb::StatementType::TRUNCATE_STATEMENT: {
      const OwnFiles files{call.session};
      const auto& table = TableToChange(call, target);
      RequireWritableFormat(*TableOf(table).metadata, "Truncate");
      ChangeTable(call, table, [&](IcebergChange& change) {
        change.Truncate(call.session);
      });
      return;
    }
    default:
      catalog::ThrowRemoteCannot(call.server, "run this statement");
  }
}

void IcebergSession::Create(RemoteCall& call, const duckdb::CreateInfo& info,
                            const RemotePath& target) {
  if (info.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT) {
    if (info.kind == catalog::Kind::Table) {
      std::ignore = DraftTable(
        call.session, irs::utils::downCast<duckdb::CreateTableInfo>(info));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("CREATE OR REPLACE is not supported in Iceberg catalogs. Please "
              "use separate Drop and Create Statements"));
  }
  const bool skips =
    info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  if (info.kind == catalog::Kind::Schema) {
    const auto& name = target.front();
    if (HasSchema(call, name)) {
      catalog::SkipOrThrow(call.session, skips,
                           catalog::NameExists(NameSet::Schemas, name));
      return;
    }
    CreateSchema(call, irs::utils::downCast<duckdb::CreateSchemaInfo>(info),
                 name);
    return;
  }
  const bool view = info.kind == catalog::Kind::View;
  if (!view && info.kind != catalog::Kind::Table) {
    catalog::ThrowRemoteCannot(call.server, "create objects of this kind");
  }
  if (DescribeRelation(call, target, nullptr)) {
    catalog::SkipOrThrow(
      call.session, skips,
      catalog::NameExists(NameSet::Relations, target.back()));
    return;
  }
  const bool gone = [&] {
    absl::MutexLock lock{&_mutex};
    return _moved && _moved->from == target;
  }();
  if (gone) {
    ThrowDroppedHere(call, "table", absl::StrJoin(target, "."));
  }
  if (!HasSchema(call, target.front())) {
    irs::ThrowSqlError(catalog::NameMissing(NameSet::Schemas, target.front()));
  }
  if (!view) {
    CreateTable(call, irs::utils::downCast<duckdb::CreateTableInfo>(info),
                target);
    return;
  }
  if (!_rest.Can(IcebergCan::CreateView)) {
    catalog::ThrowRemoteCannot(call.server, "create views");
  }
  auto draft =
    DraftView(call, irs::utils::downCast<duckdb::CreateViewInfo>(info), target);
  absl::MutexLock lock{&_mutex};
  _created_views.push_back(std::move(draft));
}

void IcebergSession::CreateSchema(RemoteCall& call,
                                  const duckdb::CreateSchemaInfo& info,
                                  std::string_view name) {
  if (!info.owner.empty()) {
    catalog::ThrowRemoteCannot(call.server, "create a schema for a role");
  }
  if (!KnowsSchema(name).value_or(true)) {
    ThrowDroppedHere(call, "schema", name);
  }
  auto properties = PropertiesFrom(call.session, info.options);
  absl::MutexLock lock{&_mutex};
  if (!properties.empty()) {
    _changed_schemas.push_back({
      .name = std::string{name},
      .updates = std::move(properties),
    });
  }
  _created_schemas.emplace_back(name);
}

void IcebergSession::CreateTable(RemoteCall& call,
                                 const duckdb::CreateTableInfo& info,
                                 const RemotePath& target) {
  const auto& settings = _rest.Settings();
  const bool staged = settings.stage_create_tables;
  {
    absl::MutexLock lock{&_mutex};
    RequireOnly(staged);
  }
  auto draft = DraftTable(call.session, info);
  for (const auto& column : info.columns) {
    WarnOfLosses(call.session, column.name, column.type);
  }
  if (draft->location.empty() && settings.location_from_namespace) {
    const auto properties = PropertiesOf(call, target.front());
    if (const auto it = properties.find(kIcebergLocation);
        it != properties.end() && !it->second.empty()) {
      draft->location =
        absl::StrCat(irs::url::WithoutSlashes(it->second), "/", target.back());
    }
  }
  auto created = _rest.Create(call, target.front(),
                              CreateTableBody(*draft, target.back(), staged));
  auto table = ReadTable(created);
  {
    absl::MutexLock asking{&_asking};
    Keep(call, {.path = target, .table = CopyOf(*table), .created = true});
  }
  auto change = std::make_unique<IcebergChange>(target, std::move(table));
  change->Create(staged,
                 staged || !settings.skip_create_table_metadata_updates);
  auto described = CopyOf(change->Table());
  absl::MutexLock lock{&_mutex};
  _changes.emplace_back(std::move(change), std::move(described));
}

void IcebergSession::Drop(RemoteCall& call, const duckdb::DropInfo& info,
                          const RemotePath& target) {
  switch (info.type) {
    case ObjectType::Schema:
      DropSchema(call, info, target.front());
      return;
    case ObjectType::Table:
      DropTable(target);
      return;
    case ObjectType::View: {
      absl::MutexLock lock{&_mutex};
      if (std::erase_if(_created_views, At(target)) == 0) {
        _dropped_views.push_back(target);
      }
      return;
    }
    default:
      catalog::ThrowRemoteCannot(call.server, "drop objects of this kind");
  }
}

void IcebergSession::DropSchema(RemoteCall& call, const duckdb::DropInfo& info,
                                std::string_view name) {
  if (info.cascade) {
    catalog::ThrowRemoteCannot(call.server, "drop a schema with its tables");
  }
  if (!HasSchema(call, name)) {
    catalog::SkipOrThrow(call.session, info.if_exists,
                         catalog::NameMissing(NameSet::Schemas, name));
    return;
  }
  const auto within = [&](const RemotePath& path) {
    return !path.empty() && path.front() == name;
  };
  absl::MutexLock lock{&_mutex};
  if ((_moved && within(_moved->to)) ||
      absl::c_any_of(_changes,
                     [&](const Changed& changed) {
                       return within(changed.change->Path());
                     }) ||
      absl::c_any_of(_created_views, [&](const RemoteObject& view) {
        return within(view.path);
      })) {
    catalog::ThrowNotEmpty(name, "Drop its tables and views first.");
  }
  std::erase_if(_changed_schemas,
                [&](const auto& known) { return known.name == name; });
  if (std::erase(_created_schemas, name) == 0) {
    _dropped_schemas.emplace_back(name);
  }
}

void IcebergSession::DropTable(const RemotePath& target) {
  std::unique_ptr<IcebergChange> dropped;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = FindChange(target);
    if (it == _changes.end() || !it->change->IsStaged()) {
      if (_moved || !_changes.empty()) {
        ThrowMixed();
      }
      _moved.emplace(Moved{.from = target});
      return;
    }
    const auto place = it - _changes.begin();
    dropped = std::move(_changes[place].change);
    _changes.erase(it);
  }
  if (_rest.Settings().remove_files_on_delete) {
    const OwnFiles files{_context};
    RemoveFilesOf(_context, *dropped);
  }
}

void IcebergSession::Alter(RemoteCall& call, const duckdb::AlterInfo& info,
                           const RemotePath& target) {
  if (target.size() == 1) {
    catalog::ThrowRemoteCannot(call.server, "change schemas");
  }
  const auto& table = TableToChange(call, target);
  switch (info.type) {
    case duckdb::AlterType::Rename:
      Rename(call, table,
             {target.front(), irs::utils::downCast<duckdb::RenameInfo>(info)
                                .new_name.GetIdentifierName()});
      return;
    case duckdb::AlterType::SetSchema:
      Rename(call, table,
             {irs::utils::downCast<duckdb::SetSchemaInfo>(info)
                .schema.GetIdentifierName(),
              target.back()});
      return;
    case duckdb::AlterType::Comment:
      ChangeTable(call, table, [&](IcebergChange& change) {
        CommentOn(change, irs::utils::downCast<duckdb::CommentInfo>(info));
      });
      return;
    case duckdb::AlterType::Table:
      ChangeTable(call, table, [&](IcebergChange& change) {
        AlterTable(call.session, change,
                   irs::utils::downCast<duckdb::AlterTableInfo>(info));
      });
      return;
    default:
      catalog::ThrowRemoteCannot(call.server, "change this");
  }
}

void IcebergSession::Rename(RemoteCall& call, const RemoteObject& table,
                            RemotePath to) {
  if (DescribeRelation(call, to, nullptr)) {
    irs::ThrowSqlError(catalog::NameExists(NameSet::Relations, to.back()));
  }
  auto renamed = CopyOf(TableOf(table));
  renamed->changed = true;
  {
    absl::MutexLock lock{&_mutex};
    if (_moved || !_changes.empty()) {
      ThrowMixed();
    }
    _moved.emplace(Moved{
      .from = table.path,
      .to = to,
      .table = std::move(renamed),
    });
  }
  catalog::RemoteChanged(*this, to);
}

std::optional<RemoteKeys> IcebergSession::KnownKeys(
  std::string_view type, std::string_view path) const {
  absl::MutexLock lock{&_mutex};
  RemoteKeys best;
  size_t longest = 0;
  bool known = false;
  for (const auto& storage : _storage) {
    for (const auto& keys : storage.keys) {
      const auto length = keys->GetType() == type
                            ? catalog::MatchedLength(keys->GetScope(), path)
                            : std::nullopt;
      if (length && (!best || *length > longest)) {
        best = keys;
        longest = *length;
      }
    }
    known = known || HoldsFile(*storage.table, path);
  }
  return best || known ? std::optional{std::move(best)} : std::nullopt;
}

std::shared_ptr<const RemoteObject> IcebergSession::TableWithFile(
  std::string_view path) {
  auto& state = State();
  absl::MutexLock lock{&state.mutex};
  for (const auto& [_, described] : state.seen) {
    const auto& object = described.object;
    if (object->kind == RemoteKind::Table &&
        HoldsFile(TableOf(*object), path)) {
      return object;
    }
  }
  return nullptr;
}

RemoteKeys IcebergSession::KeysFor(RemoteCall& call, std::string_view type,
                                   std::string_view path) {
  if (!_rest.Settings().vended_credentials) {
    return nullptr;
  }
  if (auto known = KnownKeys(type, path)) {
    return std::move(*known);
  }
  const auto table = TableWithFile(path);
  if (!table) {
    return nullptr;
  }
  AskKeys(call, table->path, TableOf(*table));
  return KnownKeys(type, path).value_or(nullptr);
}

void IcebergSession::AskKeys(RemoteCall& call, const RemotePath& path,
                             const IcebergTable& table) {
  if (!_rest.Settings().vended_credentials) {
    return;
  }
  absl::MutexLock asking{&_asking};
  const bool known = [&] {
    absl::MutexLock lock{&_mutex};
    return absl::c_any_of(_storage, At(path));
  }();
  if (!known) {
    Keep(call, {.path = path, .table = CopyOf(table)});
  }
}

void IcebergSession::Keep(RemoteCall& call, Storage storage) {
  const auto& settings = _rest.Settings();
  if (settings.vended_credentials) {
    storage.keys = KeysOf(call, settings, storage.path, *storage.table);
  }
  absl::MutexLock lock{&_mutex};
  const auto it = absl::c_find_if(_storage, At(storage.path));
  if (it == _storage.end()) {
    _storage.push_back(std::move(storage));
  } else {
    storage.created |= it->created;
    *it = std::move(storage);
  }
}

void IcebergSession::TakeKeys(RemoteCall& call, const RemoteObject& table,
                              std::vector<api::StorageCredential> credentials) {
  auto copy = CopyOf(TableOf(table));
  copy->credentials = std::move(credentials);
  absl::MutexLock asking{&_asking};
  Keep(call, {.path = table.path, .table = std::move(copy)});
}

RemoteKeys IcebergSession::RenewKeys(RemoteCall& call,
                                     const duckdb::KeyValueSecret& seen) {
  absl::MutexLock asking{&_asking};
  RemotePath path;
  std::unique_ptr<IcebergTable> table;
  {
    absl::MutexLock lock{&_mutex};
    for (const auto& storage : _storage) {
      const auto* keys = FindLike(storage.keys, seen);
      if (!keys) {
        continue;
      }
      if (keys->get() != &seen) {
        return *keys;
      }
      path = storage.path;
      table = CopyOf(*storage.table);
      break;
    }
  }
  if (!table) {
    return nullptr;
  }
  if (_rest.Can(IcebergCan::GetKeys)) {
    table->credentials = _rest.Keys(call, path, {});
  } else if (auto loaded = _rest.Table(call, path)) {
    TakeLogin(*table, *loaded);
  } else {
    return nullptr;
  }
  Keep(call, {.path = path, .table = std::move(table)});
  absl::MutexLock lock{&_mutex};
  const auto& keys = absl::c_find_if(_storage, At(path))->keys;
  for (const auto& given : keys) {
    given->WaitWithRenewal();
  }
  const auto* renewed = FindLike(keys, seen);
  return renewed ? *renewed : keys.size() == 1 ? keys.front() : nullptr;
}

bool IcebergSession::MadeFile(std::string_view path) const {
  absl::MutexLock lock{&_mutex};
  return absl::c_any_of(_storage, [&](const Storage& storage) {
    return storage.created && HoldsFile(*storage.table, path);
  });
}

catalog::CommitResult IcebergSession::Commit(RemoteCall& call) {
  std::erase_if(_changes, [](const Changed& changed) {
    return changed.change->Steps().empty();
  });
  const auto views = _created_views.size() + _dropped_views.size();
  const bool others = !_changes.empty() || _moved ||
                      !_created_schemas.empty() || !_changed_schemas.empty() ||
                      !_dropped_schemas.empty();
  if (views == 0 && !others) {
    return catalog::CommitResult::Done;
  }
  if (views > 1 || (views == 1 && others)) {
    ThrowNotAtomic(
      "view changes atomically with other catalog changes; commit each view "
      "create or drop separately");
  }
  const OwnFiles files{call.session};
  bool sent = false;
  absl::Cleanup partly = [&] {
    if (sent) {
      call.session.WarnUserNoThrow(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_WARNING),
        ERR_MSG("server \"", call.server.header.name,
                "\" has already made other changes of this transaction")));
    }
  };
  const auto outcome = Send(call, sent);
  std::move(partly).Cancel();
  return outcome == IcebergOutcome::Done ? catalog::CommitResult::Done
                                         : catalog::CommitResult::Unknown;
}

IcebergOutcome IcebergSession::Send(RemoteCall& call, bool& sent) {
  const auto ask = [&](Method method, std::string path,
                       std::string_view body = {}, std::string query = {}) {
    const auto outcome = _rest.Change(call, {
                                              .method = method,
                                              .path = std::move(path),
                                              .query = std::move(query),
                                              .body = body,
                                            });
    sent = true;
    return outcome == IcebergOutcome::Done;
  };
  for (const auto& schema : _created_schemas) {
    api::CreateNamespaceRequest request;
    request._namespace.value = absl::StrSplit(schema, '.');
    request.properties = PropertiesOf(call, schema);
    if (!ask(Method::Post, "/namespaces", ToJson(request))) {
      return IcebergOutcome::Unknown;
    }
  }
  for (auto& changed : _changed_schemas) {
    if (absl::c_linear_search(_created_schemas, changed.name)) {
      continue;
    }
    api::UpdateNamespacePropertiesRequest request;
    request.removals = std::move(changed.removals);
    request.updates = std::move(changed.updates);
    if (!ask(Method::Post,
             absl::StrCat(_rest.SchemaPath(changed.name), "/properties"),
             ToJson(request))) {
      return IcebergOutcome::Unknown;
    }
  }
  if (!_changes.empty()) {
    std::vector<IcebergChange*> changes;
    changes.reserve(_changes.size());
    for (const auto& changed : _changes) {
      changes.push_back(changed.change.get());
    }
    const auto outcome = CommitTables(
      call, _rest, changes,
      [&](const RemotePath& path) { return LoadTable(call, path); });
    sent = true;
    _changes.clear();
    if (outcome != IcebergOutcome::Done) {
      return outcome;
    }
  }
  if (_moved && _moved->to.empty()) {
    if (!ask(
          Method::Delete, _rest.PathOf(_moved->from, "tables"), {},
          absl::StrCat("purgeRequested=",
                       _rest.Settings().purge_requested ? "true" : "false"))) {
      return IcebergOutcome::Unknown;
    }
  } else if (_moved) {
    api::RenameTableRequest request;
    request.source = IdentifierOf(_moved->from);
    request.destination = IdentifierOf(_moved->to);
    if (!ask(Method::Post, "/tables/rename", ToJson(request))) {
      return IcebergOutcome::Unknown;
    }
  }
  for (const auto& path : _dropped_views) {
    if (!ask(Method::Delete, _rest.PathOf(path, "views"))) {
      return IcebergOutcome::Unknown;
    }
  }
  for (const auto& view : _created_views) {
    if (!ask(Method::Post,
             absl::StrCat(_rest.SchemaPath(view.path.front()), "/views"),
             CreateViewBody(view))) {
      return IcebergOutcome::Unknown;
    }
  }
  for (const auto& schema : _dropped_schemas) {
    if (!ask(Method::Delete, _rest.SchemaPath(schema))) {
      return IcebergOutcome::Unknown;
    }
  }
  return IcebergOutcome::Done;
}

void IcebergSession::Rollback() noexcept {
  if (_changes.empty() || !_rest.Settings().remove_files_on_delete) {
    return;
  }
  _context.ClearInterrupt();
  _context.SetDeadline({});
  const OwnFiles files{_context};
  for (const auto& changed : _changes) {
    RemoveFilesOf(_context, *changed.change);
  }
}

IcebergCall::IcebergCall(duckdb::ClientContext& context, catalog::Oid server)
  : call{catalog::CallOf(context,
                         ConnectionContext::Get(context).View().Get(server))},
    session{irs::utils::downCast<IcebergSession>(
      ConnectionContext::Get(context).Transaction().Remote(context,
                                                           call.server))} {}

}  // namespace sdb::remote
