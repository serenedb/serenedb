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
#include <absl/time/time.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/table_column.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/sql_dialect.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/planner/table_filter_set.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.h"
#include "catalog/instance_directory.h"
#include "catalog/kind.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/role_graph.h"

namespace sdb::catalog {

enum class CommitKind : uint8_t {
  None,
  AtCommit,
  Transaction,
};

enum class CommitResult : uint8_t {
  Done,
  Unknown,
};

enum class RemoteKind : uint8_t {
  Namespace,
  Table,
  View,
  Type,
  Index,
};

enum class WriteKind : uint8_t {
  Insert,
  Update,
  Delete,
};

enum class RowIdentity : uint8_t {
  None,
  InTransaction,
  Stable,
};

using RemotePath = std::vector<std::string>;

struct SourceOption {
  std::string_view name;
  std::string_view alias;
  duckdb::LogicalType type;
  std::string_view forced;
  bool password = false;
  bool any_owner = false;
};

struct RemoteCall {
  duckdb::ClientContext& session;
  const RoleAccess& secrets_of;
  absl::Time deadline = absl::InfiniteFuture();
  bool fresh = false;
};

struct RemoteColumn {
  std::string name;
  std::string remote_type;
  std::string default_text;
  std::string comment;
  duckdb::LogicalType type;
  bool not_null = false;
  bool generated = false;
};

struct RemoteOwn {
  virtual ~RemoteOwn() = default;
};

struct RemoteObject {
  RemotePath path;
  std::vector<RemoteColumn> columns;
  std::vector<std::vector<uint32_t>> keys;
  std::vector<duckdb::LogicalType> row_id;
  std::vector<duckdb::column_t> row_id_columns;
  duckdb::virtual_column_map_t virtual_columns;
  std::optional<uint64_t> rows;
  std::string text;
  std::string comment;
  std::shared_ptr<const RemoteOwn> own;
  uint64_t number = 0;
  RemoteKind kind = RemoteKind::Table;
  RowIdentity row_identity = RowIdentity::None;
};

struct RemoteOrder {
  uint32_t column = 0;
  duckdb::OrderType order = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct ReadRequest {
  std::span<const duckdb::column_t> columns;
  const duckdb::TableFilterSet* filters = nullptr;
  std::span<const RemoteOrder> order;
  std::optional<uint64_t> limit;
  uint64_t offset = 0;
  const duckdb::BoundAtClause* at = nullptr;
  uint32_t readers = 1;
};

struct WriteRequest {
  WriteKind kind = WriteKind::Insert;
  std::span<const uint32_t> given;
  std::span<const uint32_t> defaults;
  const duckdb::OnConflictInfo* on_conflict = nullptr;
  const duckdb::FunctionData* read = nullptr;
  bool in_merge = false;
};

class RemoteRows {
 public:
  virtual ~RemoteRows() = default;

  virtual bool Next(duckdb::DataChunk& out) = 0;
};

class RemoteSink {
 public:
  virtual ~RemoteSink() = default;

  virtual std::unique_ptr<RemoteSink> Another() { return nullptr; }
  virtual void Write(duckdb::DataChunk& in) = 0;
  virtual void Written(duckdb::DataChunk& files);
  virtual uint64_t Finish() = 0;
};

struct FileLayout;
class Source;

struct RemoteState {
  struct Seen {
    std::shared_ptr<const RemoteObject> object;
    bool asked = false;
  };

  ObjectPtr server;
  std::shared_ptr<Source> source;
  irs::containers::NodeHashMap<std::string, Seen> seen;
  std::vector<RemotePath> changed;
  CommitKind commit = CommitKind::None;
  bool read_only = false;
};

class RemoteSession {
 public:
  virtual ~RemoteSession() = default;

  virtual void List(RemoteCall& call, const RemotePath& parent,
                    absl::FunctionRef<void(RemoteObject)> found) = 0;
  virtual std::shared_ptr<RemoteObject> Describe(
    RemoteCall& call, NameSet set, const RemotePath& path,
    const duckdb::BoundAtClause* at) = 0;
  virtual std::shared_ptr<RemoteObject> Planned(
    RemoteCall& call, const duckdb::SQLStatement& create,
    const RemotePath& target);
  virtual bool Unchanged(RemoteCall& call, const RemoteObject& object);

  virtual std::vector<std::unique_ptr<RemoteRows>> Read(
    RemoteCall& call, const RemoteObject& object, const ReadRequest& request);
  virtual duckdb::TableFunction Files(
    RemoteCall& call, const std::shared_ptr<const RemoteObject>& object,
    const duckdb::BoundAtClause* at,
    std::unique_ptr<duckdb::FunctionData>& bind_data);
  virtual std::unique_ptr<RemoteRows> Fetch(RemoteCall& call,
                                            const RemoteObject& object,
                                            duckdb::DataChunk& row_ids,
                                            std::span<const uint32_t> columns);
  virtual std::unique_ptr<FileLayout> Layout(RemoteCall& call,
                                             const RemoteObject& object,
                                             const WriteRequest& request);
  virtual std::unique_ptr<RemoteSink> Write(RemoteCall& call,
                                            const RemoteObject& object,
                                            const WriteRequest& request);
  virtual void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
                      const RemotePath& target);
  virtual std::unique_ptr<RemoteRows> Query(
    RemoteCall& call, std::string_view text,
    std::span<const duckdb::Value> parameters);

  virtual CommitResult Commit(RemoteCall& call) = 0;
  virtual void Rollback() noexcept = 0;

  RemoteState& State() noexcept { return _state; }
  const RemoteState& State() const noexcept { return _state; }

 private:
  RemoteState _state;
};

struct Described {
  std::shared_ptr<const RemoteObject> object;
  bool asked = false;
};

class Descriptions final {
 public:
  Described Get(RemoteCall& call, RemoteSession& session, NameSet set,
                const RemotePath& path, const duckdb::BoundAtClause* at,
                absl::Duration max_staleness) ABSL_LOCKS_EXCLUDED(_mutex);
  bool Holds(RemoteCall& call, RemoteSession& session, uint64_t number,
             absl::Duration max_staleness) ABSL_LOCKS_EXCLUDED(_mutex);
  void Forget(const RemotePath& path) ABSL_LOCKS_EXCLUDED(_mutex);
  void Clear() ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  struct Entry {
    Entry(NameSet set, RemotePath path, const duckdb::BoundAtClause* at);

    const NameSet set;
    const RemotePath path;
    const std::unique_ptr<const duckdb::BoundAtClause> at;
    std::atomic<bool> asking{false};
    std::shared_ptr<const RemoteObject> object;
    absl::Time read_at = absl::InfinitePast();
    absl::Time asked_at = absl::InfinitePast();
    uint64_t answer = 0;
    uint64_t question = 0;
  };

  void Keep(std::string_view key, Entry& entry, uint64_t question,
            absl::Time asked_at, std::shared_ptr<const RemoteObject> object)
    ABSL_LOCKS_EXCLUDED(_mutex);

  absl::Mutex _mutex;
  irs::containers::NodeHashMap<std::string, std::shared_ptr<Entry>> _entries
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, std::shared_ptr<Entry>> _numbers
    ABSL_GUARDED_BY(_mutex);
  uint64_t _questions ABSL_GUARDED_BY(_mutex) = 0;
};

class Source {
 public:
  Source() noexcept;
  virtual ~Source() = default;

  virtual CommitKind Connect(RemoteCall& call) = 0;
  virtual std::unique_ptr<RemoteSession> Begin(RemoteCall& call,
                                               bool read_only) = 0;

  CommitKind Connected(RemoteCall& call);
  Descriptions& Known() noexcept { return _known; }
  uint32_t Number() const noexcept { return _number; }

 private:
  Descriptions _known;
  const uint32_t _number;
  std::atomic<uint8_t> _commit;
};

struct SourceKind {
  std::string_view name;
  std::string_view secret_type;
  std::span<const SourceOption> options;
  std::optional<RemotePath> (*default_namespace)(const Options& options);
  Options (*parse)(std::string_view attached);
  std::shared_ptr<Source> (*make)(const Options& settings);
  const remote::SqlDialect* dialect = nullptr;
  absl::Duration max_staleness = absl::InfiniteDuration();
  bool time_travel = false;
  bool reads_files = false;
  bool fills_defaults = false;
  bool update_needs_whole_row = false;
  bool merge_matches_twice = false;
  bool writes_in_ctes = false;
  bool parallel_deletes = false;
  bool on_conflict = false;
};

class Sources final {
 public:
  std::shared_ptr<Source> Get(const SourceKind& kind, const Options& settings)
    ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  absl::Mutex _mutex;
  irs::containers::NodeHashMap<std::string, std::weak_ptr<Source>> _sources
    ABSL_GUARDED_BY(_mutex);
};

class RunningServer final : public Running {
 public:
  std::shared_ptr<Source> SourceOf(duckdb::ClientContext& context,
                                   const Object& server)
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::shared_ptr<const InstanceDirectory> DirectoryOf(
    duckdb::ClientContext& context, const Object& server)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void Dropped() noexcept final ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  absl::Mutex _mutex;
  std::shared_ptr<Source> _source ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const InstanceDirectory> _directory ABSL_GUARDED_BY(_mutex);
};

const SourceKind& SourceKindOf(const Object& server);
const Object* FindWrapper(std::string_view source);
std::optional<RemotePath> DefaultNamespaceOf(const Object& server);

std::shared_ptr<ServerDefinition> AttachedServer(duckdb::ClientContext& context,
                                                 std::string_view attached,
                                                 Options options);
void SetServerOption(duckdb::ClientContext& context, ServerDefinition& server,
                     std::string_view name, duckdb::Value value, bool attached);
void DropServerOption(ServerDefinition& server, std::string_view name);
bool IsPassword(const Object& server, std::string_view option);
void CheckServer(const Object& server, const RoleAccess& owner);
void ConnectServer(duckdb::ClientContext& context, const Object& server);

std::unique_ptr<RemoteSession> BeginRemote(duckdb::ClientContext& context,
                                           const ObjectPtr& server,
                                           bool read_only);
void CommitRemote(duckdb::ClientContext& context, RemoteSession& session);
void RollbackRemote(RemoteSession& session) noexcept;
void ChangeRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                  const duckdb::SQLStatement& statement,
                  const RemotePath& target);
void RemoteChanged(RemoteSession& session, const RemotePath& path);

RemoteCall CallOf(duckdb::ClientContext& context, const Object& server);
std::shared_ptr<const RemoteObject> DescribeRemote(
  duckdb::ClientContext& context, const ObjectPtr& server,
  const RemotePath& path, const duckdb::BoundAtClause* at,
  NameSet set = NameSet::Relations, bool fresh = false);
void ListRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                const RemotePath& parent,
                absl::FunctionRef<void(RemoteObject)> found);
bool HoldsRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                 uint64_t number);
bool AskRemoteAgain(duckdb::ClientContext& context, const ObjectPtr& server);
void ForgetRemote(duckdb::ClientContext& context, const ObjectPtr& server);

}  // namespace sdb::catalog
