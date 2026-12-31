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
#include <absl/hash/hash.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>
#include <absl/types/span.h>

#include <atomic>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/catalog/secret/secrets_of.hpp"
#include "server/catalog/table_column.hpp"
#include "server/formats/copy/written_file.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/tableref/at_clause.hpp"
#include "server/remote/sql/dialect.hpp"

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

enum class FetchCost : uint8_t {
  None,
  Near,
  Far,
};

using RemotePath = std::vector<std::string>;
using RemoteKeys = std::shared_ptr<const duckdb::KeyValueSecret>;

struct SourceOption {
  std::string_view name;
  std::string_view alias;
  duckdb::LogicalType type;
  std::string_view forced;
  bool password = false;
  bool any_owner = false;
  bool in_secret = false;
  bool login = false;
};

[[noreturn]] void ThrowInvalidOption(std::string_view option,
                                     std::string_view value,
                                     std::string_view hint = {});
[[noreturn]] void ThrowInvalidOption(std::string_view option,
                                     std::string_view value,
                                     std::span<const std::string_view> choices);

template<typename T>
T ChoiceOf(std::string_view option, std::string_view value) {
  if (const auto choice =
        magic_enum::enum_cast<T>(value, magic_enum::case_insensitive)) {
    return *choice;
  }
  ThrowInvalidOption(option, value, magic_enum::enum_names<T>());
}

struct RemoteCall {
  duckdb::ClientContext& session;
  const Object& server;
  SecretsOf secrets = SecretsOf::Nobody;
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
  bool comparable = true;
  bool hidden_default = false;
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
  std::string refused;
  std::string location;
  std::unique_ptr<const RemoteOwn> own;
  uint64_t number = 0;
  uint64_t version = 0;
  uint32_t row_ids_written = 0;
  uint32_t parameters = 0;
  RemoteKind kind = RemoteKind::Table;
  RowIdentity row_identity = RowIdentity::None;
  bool primary_key = false;
  bool named_only = false;
};

struct RemoteTypeDefinition final : TypeDefinition {
  RemotePath path;
};

struct RemoteQuery {
  std::vector<duckdb::Value> parameters;
  bool in_transaction = true;
  bool plain = false;
};

struct RemoteOrder {
  bool operator==(const RemoteOrder&) const = default;

  uint32_t column = 0;
  duckdb::OrderType direction = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct ReadRequest {
  std::span<const duckdb::column_t> columns;
  std::span<const duckdb::column_t> filter_columns;
  const duckdb::TableFilterSet* filters = nullptr;
  std::span<const RemoteOrder> order;
  std::optional<uint64_t> limit;
  uint64_t offset = 0;
  const RemoteQuery* query = nullptr;
  uint32_t readers = 1;
};

struct WriteRequest {
  WriteKind kind = WriteKind::Insert;
  bool in_merge = false;
  std::span<const uint32_t> given;
  std::span<const uint32_t> defaults;
  const duckdb::OnConflictInfo* on_conflict = nullptr;
  const duckdb::FunctionData* read = nullptr;
};

class RemoteRows {
 public:
  virtual ~RemoteRows() = default;

  virtual bool Next(duckdb::DataChunk& out) = 0;
  virtual uint64_t Batch() const noexcept { return 0; }
};

class RemoteSink {
 public:
  virtual ~RemoteSink() = default;

  virtual std::unique_ptr<RemoteSink> Another();
  virtual void Write(duckdb::DataChunk&) { SDB_ASSERT(false); }
  virtual void Written(
    std::span<const std::unique_ptr<duckdb::CopyToFileInfo>>) {
    SDB_ASSERT(false);
  }
  virtual uint64_t Finish() = 0;
};

struct FileLayout;
class Source;

struct RemoteNameView {
  NameSet set = NameSet::Relations;
  std::span<const std::string> path;
  std::string_view at;
};

struct RemoteName {
  explicit RemoteName(const RemoteNameView& name)
    : set{name.set}, path{name.path.begin(), name.path.end()}, at{name.at} {}

  operator RemoteNameView() const noexcept { return {set, path, at}; }

  NameSet set;
  RemotePath path;
  std::string at;
};

inline bool operator==(const RemoteNameView& left,
                       const RemoteNameView& right) noexcept {
  return left.set == right.set && left.at == right.at &&
         absl::c_equal(left.path, right.path);
}

template<typename H>
H AbslHashValue(H state, const RemoteNameView& name) {
  return H::combine(std::move(state), name.set, name.at,
                    absl::MakeConstSpan(name.path));
}

template<typename T>
using RemoteNames = irs::containers::NodeHashMap<
  RemoteName, T, absl::TransparentHash<RemoteName, RemoteNameView>>;

using RemoteList = std::vector<std::shared_ptr<const RemoteObject>>;

struct Described {
  std::shared_ptr<const RemoteObject> object;
  std::unique_ptr<const Object> as_object;
  bool asked = false;
};

struct AsOf {
  uint64_t question = 0;
  absl::Time time;
};

struct RemoteState {
  bool Unchanged() const ABSL_LOCKS_EXCLUDED(mutex);

  const Object* server = nullptr;
  ObjectPtr unnamed;
  std::shared_ptr<Source> source;
  std::optional<AsOf> as_of;
  CommitKind commit = CommitKind::None;
  bool read_only = false;
  mutable absl::Mutex mutex;
  RemoteNames<Described> seen ABSL_GUARDED_BY(mutex);
  RemoteNames<std::shared_ptr<const RemoteList>> listed ABSL_GUARDED_BY(mutex);
  std::vector<RemoteNames<Described>::node_type> replaced
    ABSL_GUARDED_BY(mutex);
  std::vector<RemotePath> changed ABSL_GUARDED_BY(mutex);
};

class RemoteSession {
 public:
  virtual ~RemoteSession() = default;

  virtual void List(RemoteCall& call, const RemotePath& parent,
                    std::string_view like,
                    absl::FunctionRef<void(RemoteObject)> found) = 0;
  virtual std::optional<RemoteObject> Describe(
    RemoteCall& call, NameSet set, const RemotePath& path,
    const duckdb::BoundAtClause* at) = 0;
  virtual RemoteObject Planned(RemoteCall& call,
                               const duckdb::SQLStatement& create,
                               const RemotePath& target);
  virtual bool Unchanged(RemoteCall&, const RemoteObject&) { return false; }

  virtual std::vector<std::unique_ptr<RemoteRows>> Read(
    RemoteCall& call, const RemoteObject& object, const ReadRequest& request);
  virtual duckdb::TableFunction Files(
    RemoteCall& call, const std::shared_ptr<const RemoteObject>& object,
    const duckdb::BoundAtClause* at,
    std::unique_ptr<duckdb::FunctionData>& bind_data);
  virtual std::unique_ptr<RemoteRows> Fetch(RemoteCall& call,
                                            const RemoteObject& object,
                                            std::span<const uint32_t> key,
                                            duckdb::DataChunk& values,
                                            std::span<const uint32_t> columns);
  virtual FetchCost Fetches(RemoteCall&, const RemoteObject&) {
    return FetchCost::None;
  }
  virtual std::unique_ptr<FileLayout> Layout(RemoteCall&, const RemoteObject&,
                                             const WriteRequest&) {
    return nullptr;
  }
  virtual std::unique_ptr<RemoteSink> Write(RemoteCall& call,
                                            const RemoteObject& object,
                                            const WriteRequest& request);
  virtual void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
                      const RemotePath& target);
  virtual RemoteObject DescribeQuery(RemoteCall& call, std::string_view text,
                                     bool in_transaction);

  virtual RemoteKeys KeysFor(RemoteCall&, std::string_view, std::string_view) {
    return nullptr;
  }
  virtual RemoteKeys RenewKeys(RemoteCall&, const duckdb::KeyValueSecret&) {
    return nullptr;
  }
  virtual bool MadeFile(std::string_view) const { return false; }

  virtual CommitResult Commit(RemoteCall&) { return CommitResult::Done; }
  virtual void Rollback() noexcept {}

  RemoteState& State() noexcept { return _state; }
  const RemoteState& State() const noexcept { return _state; }

 private:
  RemoteState _state;
};

class Descriptions final {
 public:
  AsOf Now() ABSL_LOCKS_EXCLUDED(_mutex);
  Described Get(RemoteCall& call, RemoteSession& session,
                const RemoteNameView& name, const duckdb::BoundAtClause* at,
                absl::Duration max_staleness) ABSL_LOCKS_EXCLUDED(_mutex);
  std::shared_ptr<const RemoteObject> Put(NameSet set, const AsOf& as_of,
                                          RemoteObject object)
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::shared_ptr<const RemoteObject> Last(const RemoteNameView& name)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void ForEachIn(NameSet set, std::string_view schema,
                 absl::FunctionRef<void(std::string_view)> found)
    ABSL_LOCKS_EXCLUDED(_mutex);
  std::shared_ptr<const RemoteObject> GetQuery(RemoteCall& call,
                                               RemoteSession& session,
                                               std::string_view text,
                                               bool in_transaction,
                                               absl::Duration max_staleness)
    ABSL_LOCKS_EXCLUDED(_mutex);
  bool Holds(RemoteCall& call, RemoteSession& session, uint64_t number,
             absl::Duration max_staleness) ABSL_LOCKS_EXCLUDED(_mutex);
  void Forget(const RemotePath& path, bool with_types = false)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void ForgetQuery(std::string_view text) ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  struct Entry {
    Entry(const RemoteNameView& name, const duckdb::BoundAtClause* at);

    const RemoteName name;
    const std::unique_ptr<const duckdb::BoundAtClause> at;
    std::atomic<bool> asking{false};
    std::shared_ptr<const RemoteObject> object;
    AsOf answer{.time = absl::InfinitePast()};
    AsOf question{.time = absl::InfinitePast()};
  };
  using EntryPtr = std::shared_ptr<Entry>;

  struct ByName {
    using is_transparent = void;

    static RemoteNameView Of(const RemoteNameView& name) noexcept {
      return name;
    }
    static RemoteNameView Of(const EntryPtr& entry) noexcept {
      return entry->name;
    }
    size_t operator()(const auto& named) const noexcept {
      return absl::HashOf(Of(named));
    }
    bool operator()(const auto& left, const auto& right) const noexcept {
      return Of(left) == Of(right);
    }
  };

  struct Query {
    std::shared_ptr<const RemoteObject> object;
    absl::Time read_at;
  };

  AsOf Next() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  const EntryPtr& EntryFor(const RemoteNameView& name,
                           const duckdb::BoundAtClause* at)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::shared_ptr<const RemoteObject> Keep(Entry& entry, const AsOf& as_of,
                                           std::optional<RemoteObject> object)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  irs::containers::FlatHashSet<EntryPtr, ByName, ByName> _entries
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, EntryPtr> _numbers
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<std::string, Query> _queries
    ABSL_GUARDED_BY(_mutex);
  uint64_t _questions ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _forgotten ABSL_GUARDED_BY(_mutex) = 0;
};

class Source {
 public:
  Source() noexcept;
  virtual ~Source() = default;

  virtual void Connect(RemoteCall& call) = 0;
  virtual std::unique_ptr<RemoteSession> Begin(RemoteCall& call,
                                               bool read_only) = 0;

  Descriptions& Known() noexcept { return _known; }
  uint32_t Number() const noexcept { return _number; }

 private:
  Descriptions _known;
  const uint32_t _number;
};

struct SourceKind {
  std::string_view name;
  std::string_view secret_type;
  std::span<const SourceOption> options;
  std::optional<RemotePath> (*default_namespace)(const Options& options);
  Options (*parse)(std::string_view attached);
  std::shared_ptr<Source> (*make)(const Options& settings, bool restricted);
  void (*complete)(RemoteCall& call, const duckdb::KeyValueSecret* secret,
                   Options& settings) = nullptr;
  std::unique_ptr<duckdb::Expression> (*fill)(
    duckdb::ClientContext& context, const RemoteObject& object, uint32_t column,
    std::unique_ptr<duckdb::Expression> given) = nullptr;
  const remote::SqlDialect* dialect = nullptr;
  absl::Duration max_staleness = absl::InfiniteDuration();
  CommitKind commit = CommitKind::None;
  bool time_travel = false;
  bool reads_files = false;
  bool update_needs_whole_row = false;
  bool writes_in_ctes = false;
  bool parallel_deletes = false;
  bool on_conflict = false;
};

class Sources final {
 public:
  static Sources& Get();

  bool Any() const noexcept { return _any.load(std::memory_order_relaxed); }
  std::shared_ptr<Source> With(const SourceKind& kind, const Options& settings,
                               bool restricted) ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  std::atomic<bool> _any{false};
  absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::string, std::weak_ptr<Source>> _sources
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
  void Forget() ABSL_LOCKS_EXCLUDED(_mutex);
  void Dropped() noexcept final ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  struct MadeFrom {
    bool operator==(const MadeFrom&) const = default;

    std::shared_ptr<const Definition> server;
    std::shared_ptr<const Definition> secret;
    bool restricted = false;
  };

  absl::Mutex _mutex;
  std::shared_ptr<Source> _source ABSL_GUARDED_BY(_mutex);
  MadeFrom _made_from ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const InstanceDirectory> _directory ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const Definition> _loaded_from ABSL_GUARDED_BY(_mutex);
};

const SourceKind* FindSourceKind(std::string_view name);
const SourceOption* FindSourceOption(const SourceKind& kind,
                                     std::string_view name);
void SetSourceOption(const SourceKind& kind, Options& options,
                     std::string_view name, duckdb::Value value);
const SourceKind& SourceKindOf(const Object& server);
std::optional<RemotePath> DefaultNamespaceOf(duckdb::ClientContext& context,
                                             const Object& server);

std::shared_ptr<ServerDefinition> AttachedServer(duckdb::ClientContext& context,
                                                 std::string_view attached,
                                                 Options options);
bool HasServerOption(const ServerDefinition& server, std::string_view name);
void AddServerOption(duckdb::ClientContext& context, SecretsOf secrets,
                     ServerDefinition& server, std::string_view name,
                     duckdb::Value value);
void SetServerOption(duckdb::ClientContext& context, SecretsOf secrets,
                     ServerDefinition& server, std::string_view name,
                     duckdb::Value value);
void DropServerOption(ServerDefinition& server, std::string_view name);
bool IsPassword(const ServerDefinition& server, std::string_view option);
void CheckServer(const Object& server, const RoleAccess& owner);
void ConnectServer(duckdb::ClientContext& context, const Object& server);

std::unique_ptr<RemoteSession> BeginRemote(duckdb::ClientContext& context,
                                           const Object& server,
                                           bool read_only);
void CommitRemote(duckdb::ClientContext& context, RemoteSession& session);
void RollbackRemote(RemoteSession& session) noexcept;
void ChangeRemote(duckdb::ClientContext& context, const Object& server,
                  const duckdb::SQLStatement& statement,
                  const RemotePath& target);
void RemoteChanged(RemoteSession& session, const RemotePath& path);
void ForgetRemote(duckdb::ClientContext& context, Source& source,
                  const RemoteObject& object) noexcept;
void RequireWritable(const RemoteSession& session);

RemoteCall CallOf(duckdb::ClientContext& context, const Object& server);
const std::shared_ptr<const RemoteObject>& DescribeRemote(
  duckdb::ClientContext& context, const Object& server, const RemotePath& path,
  const duckdb::BoundAtClause* at, NameSet set = NameSet::Relations,
  bool fresh = false);
const std::shared_ptr<const RemoteObject>& GetRemote(
  duckdb::ClientContext& context, const Object& server, const RemotePath& path);
const Object* FindRemoteObject(duckdb::ClientContext& context,
                               const Object& server, const RemotePath& path,
                               NameSet set);
bool SpellRemote(duckdb::ClientContext& context, const Object& server,
                 NameSet set, RemotePath& path);
inline const RemoteTypeDefinition* RemoteTypeOf(const Object& object) noexcept {
  return object.header.kind == Kind::Type && object.header.oid == 0
           ? static_cast<const RemoteTypeDefinition*>(object.definition.get())
           : nullptr;
}
std::shared_ptr<const RemoteObject> DescribeRemoteQuery(
  duckdb::ClientContext& context, const Object& server, std::string_view text,
  bool in_transaction);
void ListRemote(
  duckdb::ClientContext& context, const Object& server,
  const RemotePath& parent,
  absl::FunctionRef<void(std::shared_ptr<const RemoteObject>)> found);
void ForEachKnownRemote(const RemoteState& state, NameSet set,
                        std::string_view schema,
                        absl::FunctionRef<void(std::string_view)> found);
bool HoldsRemote(duckdb::ClientContext& context, const Object& server,
                 uint64_t number);
bool AskRemoteAgain(RemoteSession& session);

irs::pg::SqlErrorData NameExists(NameSet set, std::string_view name);
irs::pg::SqlErrorData NameMissing(NameSet set, std::string_view name);
void SkipOrThrow(duckdb::ClientContext& context, bool skips,
                 irs::pg::SqlErrorData problem);
[[noreturn]] void ThrowNotEmpty(std::string_view schema, std::string_view hint);

bool MadeRemoteFile(duckdb::ClientContext& context, std::string_view path);

struct FoundKeys {
  Oid server = 0;
  RemoteKeys keys;
};

FoundKeys FindRemoteKeys(duckdb::ClientContext& context, std::string_view type,
                         std::string_view path);
RemoteKeys RenewRemoteKeys(duckdb::ClientContext& context, Oid server,
                           const duckdb::KeyValueSecret& seen);

[[noreturn]] void ThrowCannotConnect(const Object& server,
                                     std::string_view reason);
[[noreturn]] void ThrowConnectionLost(const Object& server,
                                      std::string_view reason);
[[noreturn]] void ThrowNotConfirmed(const Object& server,
                                    std::string_view what);
[[noreturn]] void ThrowRemoteCannot(const Object& server,
                                    std::string_view what);

}  // namespace sdb::catalog
