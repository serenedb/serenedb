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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/iceberg/catalog/iceberg_change.hpp>
#include <iresearch/iceberg/catalog/iceberg_rest.hpp>
#include <iresearch/iceberg/rest_catalog/objects/storage_credential.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/remote_files.h"
#include "catalog/source.h"

namespace sdb::remote {

using IcebergProperties = duckdb::case_insensitive_map_t<std::string>;

class IcebergSession final : public catalog::RemoteSession {
 public:
  using Credentials =
    std::span<const duckdb::rest_api_objects::StorageCredential>;

  IcebergSession(duckdb::ClientContext& context, IcebergRest& rest) noexcept
    : _context{context}, _rest{rest} {}

  void List(catalog::RemoteCall& call, const catalog::RemotePath& parent,
            absl::FunctionRef<void(catalog::RemoteObject)> found) final;
  std::optional<catalog::RemoteObject> Describe(
    catalog::RemoteCall& call, catalog::NameSet set,
    const catalog::RemotePath& path, const duckdb::BoundAtClause* at) final;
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
    const catalog::WriteRequest& request) final;
  std::unique_ptr<catalog::RemoteSink> Write(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::WriteRequest& request) final;
  void Change(catalog::RemoteCall& call, const duckdb::SQLStatement& statement,
              const catalog::RemotePath& target) final;
  catalog::RemoteKeys KeysFor(catalog::RemoteCall& call, std::string_view type,
                              std::string_view path) final
    ABSL_LOCKS_EXCLUDED(_keys_mutex, _asking);
  catalog::RemoteKeys RenewKeys(catalog::RemoteCall& call,
                                const duckdb::KeyValueSecret& seen) final
    ABSL_LOCKS_EXCLUDED(_keys_mutex, _asking);
  catalog::CommitResult Commit(catalog::RemoteCall& call) final;
  void Rollback() noexcept final;

  IcebergRest& Rest() noexcept { return _rest; }
  void ChangeTable(catalog::RemoteCall& call,
                   const catalog::RemoteObject& table,
                   absl::FunctionRef<void(IcebergChange&)> edit)
    ABSL_LOCKS_EXCLUDED(_changing);
  IcebergProperties PropertiesOf(catalog::RemoteCall& call,
                                 const std::string& schema);
  size_t ChangeProperties(catalog::RemoteCall& call, const std::string& schema,
                          const IcebergProperties& updates,
                          std::span<const std::string> removals);
  void TakeKeys(catalog::RemoteCall& call, const catalog::RemoteObject& table,
                Credentials credentials)
    ABSL_LOCKS_EXCLUDED(_keys_mutex, _asking);

 private:
  struct Moved {
    catalog::RemotePath from;
    std::optional<catalog::RemoteObject> to;
  };
  struct SchemaProperties {
    std::string schema;
    IcebergProperties updates;
    std::vector<std::string> removals;
  };
  struct NewView {
    catalog::RemotePath path;
    std::string body;
  };
  struct TableKeys {
    catalog::RemotePath table;
    std::vector<catalog::RemoteKeys> keys;
  };

  IcebergChange* FindChange(const catalog::RemotePath& path) const noexcept;
  IcebergChange& AddChange(catalog::RemotePath path,
                           std::unique_ptr<IcebergTable> table);
  void RequireNoTableChanges() const;
  std::optional<catalog::RemoteObject> DescribeRelation(
    catalog::RemoteCall& call, const catalog::RemotePath& path,
    const duckdb::BoundAtClause* at);
  void ListSchema(catalog::RemoteCall& call, const std::string& schema,
                  absl::FunctionRef<void(catalog::RemoteObject)> found);

  void Create(catalog::RemoteCall& call, const duckdb::CreateInfo& info,
              const catalog::RemotePath& target);
  void CreateTable(catalog::RemoteCall& call,
                   const duckdb::CreateTableInfo& info,
                   const catalog::RemotePath& target);
  void Drop(catalog::RemoteCall& call, const duckdb::DropInfo& info,
            const catalog::RemotePath& target);
  void DropTable(const catalog::RemotePath& target);
  void Alter(catalog::RemoteCall& call, const duckdb::AlterInfo& info,
             const catalog::RemotePath& target);
  void Rename(catalog::RemoteCall& call, const catalog::RemotePath& from,
              catalog::RemotePath to);

  bool HasChanges() const noexcept;
  void CheckViews() const;
  catalog::CommitResult Send(catalog::RemoteCall& call);
  void RemoveNewFiles() noexcept;

  catalog::RemoteKeys KnownKeys(std::string_view type,
                                std::string_view path) const
    ABSL_LOCKS_EXCLUDED(_keys_mutex);
  bool KnowsKeysOf(const catalog::RemotePath& table) const
    ABSL_LOCKS_EXCLUDED(_keys_mutex);
  std::shared_ptr<const catalog::RemoteObject> TableWithFile(
    std::string_view path);
  void LoadKeys(catalog::RemoteCall& call, const catalog::RemotePath& path,
                const IcebergTable& table, Credentials credentials)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_asking) ABSL_LOCKS_EXCLUDED(_keys_mutex);

  duckdb::ClientContext& _context;
  IcebergRest& _rest;

  absl::Mutex _changing;
  std::vector<std::unique_ptr<IcebergChange>> _changes;
  std::optional<Moved> _moved;
  std::vector<std::string> _created_schemas;
  std::vector<std::string> _dropped_schemas;
  std::vector<SchemaProperties> _properties;
  std::vector<NewView> _created_views;
  std::vector<catalog::RemotePath> _dropped_views;

  absl::Mutex _asking;
  mutable absl::Mutex _keys_mutex;
  std::vector<TableKeys> _keys ABSL_GUARDED_BY(_keys_mutex);
};

IcebergSession& SessionOf(duckdb::ClientContext& context,
                          const catalog::Object& server);

}  // namespace sdb::remote
