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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <iresearch/iceberg/catalog/iceberg_change.hpp>
#include <iresearch/iceberg/catalog/iceberg_rest.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/rest_catalog/objects/storage_credential.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.hpp"
#include "catalog/oid.hpp"
#include "catalog/remote_files.hpp"
#include "catalog/source.hpp"

namespace sdb::remote {

class IcebergSession final : public catalog::RemoteSession {
 public:
  using Found = absl::FunctionRef<void(catalog::RemoteObject)>;

  IcebergSession(duckdb::ClientContext& context, IcebergRest& rest) noexcept
    : _context{context}, _rest{rest} {}

  void List(catalog::RemoteCall& call, const catalog::RemotePath& parent,
            std::string_view like, Found found) final
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::optional<catalog::RemoteObject> Describe(
    catalog::RemoteCall& call, catalog::NameSet set,
    const catalog::RemotePath& path, const duckdb::BoundAtClause* at) final
    ABSL_LOCKS_EXCLUDED(_mutex);
  catalog::RemoteObject Planned(catalog::RemoteCall& call,
                                const duckdb::SQLStatement& create,
                                const catalog::RemotePath& target) final;
  duckdb::TableFunction Files(
    catalog::RemoteCall& call,
    const std::shared_ptr<const catalog::RemoteObject>& object,
    const duckdb::BoundAtClause* at,
    std::unique_ptr<duckdb::FunctionData>& bind_data) final;
  std::unique_ptr<catalog::FileLayout> Layout(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::WriteRequest& request) final ABSL_LOCKS_EXCLUDED(_mutex);
  std::unique_ptr<catalog::RemoteSink> Write(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::WriteRequest& request) final ABSL_LOCKS_EXCLUDED(_mutex);
  void Change(catalog::RemoteCall& call, const duckdb::SQLStatement& statement,
              const catalog::RemotePath& target) final
    ABSL_LOCKS_EXCLUDED(_changing, _mutex);
  catalog::RemoteKeys KeysFor(catalog::RemoteCall& call, std::string_view type,
                              std::string_view path) final
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  catalog::RemoteKeys RenewKeys(catalog::RemoteCall& call,
                                const duckdb::KeyValueSecret& seen) final
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  bool MadeFile(std::string_view path) const final ABSL_LOCKS_EXCLUDED(_mutex);
  catalog::CommitResult Commit(catalog::RemoteCall& call) final
    ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void Rollback() noexcept final ABSL_NO_THREAD_SAFETY_ANALYSIS;

  IcebergRest& Rest() noexcept { return _rest; }
  void ChangeTable(catalog::RemoteCall& call,
                   const catalog::RemoteObject& table,
                   absl::FunctionRef<void(IcebergChange&)> edit)
    ABSL_LOCKS_EXCLUDED(_changing, _mutex);
  IcebergProperties PropertiesOf(catalog::RemoteCall& call,
                                 std::string_view schema)
    ABSL_LOCKS_EXCLUDED(_mutex);
  size_t ChangeProperties(catalog::RemoteCall& call, std::string_view schema,
                          const IcebergProperties& updates,
                          std::span<const std::string> removals)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void TakeKeys(
    catalog::RemoteCall& call, const catalog::RemoteObject& table,
    std::vector<duckdb::rest_api_objects::StorageCredential> credentials)
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);

 private:
  struct Changed {
    std::unique_ptr<IcebergChange> change;
    std::unique_ptr<const IcebergTable> table;
  };
  struct Moved {
    catalog::RemotePath from;
    catalog::RemotePath to;
    std::unique_ptr<const IcebergTable> table;
  };
  struct SchemaChange {
    std::string name;
    IcebergProperties updates;
    std::vector<std::string> removals;
  };
  struct Storage {
    catalog::RemotePath path;
    std::unique_ptr<const IcebergTable> table;
    std::vector<catalog::RemoteKeys> keys;
    bool created = false;
  };

  auto FindChange(const catalog::RemotePath& path) const noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    return absl::c_find_if(_changes, [&](const Changed& changed) {
      return changed.change->Path() == path;
    });
  }
  void RequireOnly(bool staged) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  IcebergChange* OpenChange(const catalog::RemotePath& path) const
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::optional<catalog::RemoteObject> OwnRelation(
    const catalog::RemotePath& path, const duckdb::BoundAtClause* at) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Hides(const catalog::RemotePath& path) const noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::optional<bool> KnowsSchema(std::string_view schema) const
    ABSL_LOCKS_EXCLUDED(_mutex);
  bool HasSchema(catalog::RemoteCall& call, std::string_view schema)
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::unique_ptr<IcebergTable> LoadTable(catalog::RemoteCall& call,
                                          const catalog::RemotePath& path)
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  std::optional<catalog::RemoteObject> DescribeRelation(
    catalog::RemoteCall& call, const catalog::RemotePath& path,
    const duckdb::BoundAtClause* at) ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  void DescribeAll(catalog::RemoteCall& call,
                   std::span<const catalog::RemotePath> tables, Found found)
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  void ListSchema(catalog::RemoteCall& call, std::string_view schema,
                  std::string_view like, Found found)
    ABSL_LOCKS_EXCLUDED(_asking, _mutex);

  void Create(catalog::RemoteCall& call, const duckdb::CreateInfo& info,
              const catalog::RemotePath& target)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing) ABSL_LOCKS_EXCLUDED(_mutex);
  void CreateSchema(catalog::RemoteCall& call,
                    const duckdb::CreateSchemaInfo& info, std::string_view name)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing) ABSL_LOCKS_EXCLUDED(_mutex);
  void CreateTable(catalog::RemoteCall& call,
                   const duckdb::CreateTableInfo& info,
                   const catalog::RemotePath& target)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing)
      ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  void Drop(catalog::RemoteCall& call, const duckdb::DropInfo& info,
            const catalog::RemotePath& target)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing) ABSL_LOCKS_EXCLUDED(_mutex);
  void DropSchema(catalog::RemoteCall& call, const duckdb::DropInfo& info,
                  std::string_view name)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing) ABSL_LOCKS_EXCLUDED(_mutex);
  void DropTable(const catalog::RemotePath& target)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_changing) ABSL_LOCKS_EXCLUDED(_mutex);
  void Alter(catalog::RemoteCall& call, const duckdb::AlterInfo& info,
             const catalog::RemotePath& target)
    ABSL_LOCKS_EXCLUDED(_changing, _mutex);
  void Rename(catalog::RemoteCall& call, const catalog::RemoteObject& table,
              catalog::RemotePath to) ABSL_LOCKS_EXCLUDED(_changing, _mutex);
  IcebergOutcome Send(catalog::RemoteCall& call,
                      bool& sent) ABSL_NO_THREAD_SAFETY_ANALYSIS;

  std::optional<catalog::RemoteKeys> KnownKeys(std::string_view type,
                                               std::string_view path) const
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::shared_ptr<const catalog::RemoteObject> TableWithFile(
    std::string_view path);
  void AskKeys(catalog::RemoteCall& call, const catalog::RemotePath& path,
               const IcebergTable& table) ABSL_LOCKS_EXCLUDED(_asking, _mutex);
  void Keep(catalog::RemoteCall& call, Storage storage)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_asking) ABSL_LOCKS_EXCLUDED(_mutex);

  duckdb::ClientContext& _context;
  IcebergRest& _rest;

  absl::Mutex _changing;
  absl::Mutex _asking;
  mutable absl::Mutex _mutex;
  std::vector<Changed> _changes ABSL_GUARDED_BY(_mutex);
  std::optional<Moved> _moved ABSL_GUARDED_BY(_mutex);
  std::vector<std::string> _created_schemas ABSL_GUARDED_BY(_mutex);
  std::vector<std::string> _dropped_schemas ABSL_GUARDED_BY(_mutex);
  std::vector<SchemaChange> _changed_schemas ABSL_GUARDED_BY(_mutex);
  std::vector<catalog::RemoteObject> _created_views ABSL_GUARDED_BY(_mutex);
  std::vector<catalog::RemotePath> _dropped_views ABSL_GUARDED_BY(_mutex);
  std::vector<Storage> _storage ABSL_GUARDED_BY(_mutex);
};

struct IcebergCall {
  IcebergCall(duckdb::ClientContext& context, catalog::Oid server);

  catalog::RemoteCall call;
  IcebergSession& session;
};

}  // namespace sdb::remote
