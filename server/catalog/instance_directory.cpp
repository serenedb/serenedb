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

#include "server/catalog/instance_directory.hpp"

#include <absl/algorithm/container.h>
#include <absl/status/status.h>

#include <cerrno>
#include <memory>
#include <string>
#include <system_error>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/running.hpp"
#include "server/catalog/start.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/backup/pg_control.hpp"
#include "server/storage/backup/restore.hpp"
#include "server/storage/store.hpp"

namespace sdb::catalog {
namespace {

ServerDirectory LayoutOf(const std::string& path) {
  auto root = ResolvedPath(path);
  if (root.empty()) {
    const std::error_code error{errno, std::generic_category()};
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                    ERR_MSG("could not open server directory \"", path,
                            "\": ", error.message()));
  }
  auto wal = ServerDirectory::DefaultWal(root);
  return {.directory = std::move(root), .wal = std::move(wal)};
}

Object WithoutOwner(const Object& object) {
  auto own = object;
  auto& header = own.header;
  header.owner = 0;
  header.grants.clear();
  header.grants_given = false;
  for (auto& part : header.parts) {
    part.grants.clear();
  }
  DropEmptyParts(header);
  return own;
}

}  // namespace

void AddNewOids(const Object& object, NewOids& numbers,
                absl::FunctionRef<Oid()> next) {
  const auto add = [&](Oid own) {
    if (own == 0) {
      return;
    }
    if (const auto [it, added] = numbers.try_emplace(own); added) {
      it->second = next();
    }
  };
  const auto add_columns = [&](const auto& columns) {
    for (const auto& column : columns) {
      add(column.oid);
    }
  };
  add(object.header.oid);
  absl::c_for_each(PartsOf(object), add);
  if (const auto* table = object.If<TableDefinition>()) {
    add_columns(table->columns);
  } else if (const auto* view = object.If<ViewDefinition>()) {
    add_columns(view->columns);
  } else if (const auto* sequence = object.If<SequenceDefinition>()) {
    add(sequence->counter);
  }
}

InstanceDirectory::InstanceDirectory(duckdb::ClientContext& context,
                                     const std::string& path,
                                     std::string_view database,
                                     const Header& server) {
  const auto layout = LayoutOf(path);
  const ConnectionContext::AccessScope scope{
    .catalog = true,
    .during_execution = true,
  };
  const ConnectionContext::AccessScopeGuard guard{context, scope};
  auto& files = duckdb::FileSystem::GetFileSystem(context);
  auto lock =
    FileLock::Take(files.JoinPath(layout.directory, backup::kPgVersionFile),
                   FileLock::Mode::Shared);
  const auto copy = backup::FindBackupCopy(files, layout);
  const auto snapshot = copy ? copy->pin : layout.SnapshotPath();
  if (absl::IsNotFound(lock.status()) || !files.FileExists(snapshot)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("\"", path, "\" is not a SereneDB server directory"));
  }
  if (!lock.ok()) {
    THROW_SQL_ERROR(
      ERR_CODE(absl::IsFailedPrecondition(lock.status()) ? ERRCODE_OBJECT_IN_USE
                                                         : ERRCODE_IO_ERROR),
      ERR_MSG("could not attach \"", path, "\": ", lock.status().message()));
  }
  _lock = std::move(*lock);

  const auto theirs =
    ReadInstance(context, layout, snapshot, copy ? std::string{} : layout.wal,
                 database, _oids);
  if (!theirs) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
      ERR_MSG("database \"", database, "\" does not exist in \"", path, "\""));
  }
  theirs->ForEach([&](const ObjectPtr& object) {
    if (object->header.kind == Kind::Database) {
      _oids->Set(object->header.oid, server.oid);
    }
  });
  const auto number = [&](Oid oid) { return _oids->Give(oid); };
  Operations objects;
  theirs->ForEach([&](const ObjectPtr& object) {
    if (HasStore(*theirs, *object)) {
      object->RunningAs<search::Store>().Renumber(number);
    }
    auto own = WithoutOwner(*object);
    auto& header = own.header;
    if (header.kind == Kind::Database) {
      header.name = server.name;
    }
    if (header.kind != Kind::Server) {
      objects.emplace_back(Put{Renumbered(own, number)});
    } else if (header.name != server.name) {
      const auto listed = _oids->Next();
      objects.emplace_back(Put{Renumbered(own, [&](Oid oid) {
        return oid == header.oid ? listed : number(oid);
      })});
    }
  });
  _version = CatalogVersion{}.With(objects);
}

}  // namespace sdb::catalog
