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

#include <absl/functional/function_ref.h>
#include <absl/time/time.h>

#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.h"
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
  Refused,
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
  std::optional<uint64_t> rows;
  std::string text;
  std::string comment;
  std::shared_ptr<const RemoteOwn> own;
  uint64_t number = 0;
  RemoteKind kind = RemoteKind::Table;
  RowIdentity row_identity = RowIdentity::None;
};

struct ReadRequest {
  std::span<const uint32_t> columns;
  const duckdb::QueryNode* pushed = nullptr;
  const duckdb::BoundAtClause* at = nullptr;
  uint32_t readers = 1;
};

class RemoteRows {
 public:
  virtual ~RemoteRows() = default;

  virtual bool Next(duckdb::DataChunk& out) = 0;
};

class RemoteSink {
 public:
  virtual ~RemoteSink() = default;

  virtual void Write(duckdb::DataChunk& in) = 0;
  virtual uint64_t Finish() = 0;
};

struct RemoteFile {
  std::string path;
  std::shared_ptr<const RemoteOwn> own;
};

class RemoteSession {
 public:
  virtual ~RemoteSession() = default;

  virtual void List(RemoteCall& call, const RemotePath& parent,
                    absl::FunctionRef<void(RemoteObject)> found) = 0;
  virtual std::shared_ptr<const RemoteObject> Describe(
    RemoteCall& call, const RemotePath& path,
    const duckdb::BoundAtClause* at) = 0;
  virtual bool Unchanged(RemoteCall& call, const RemoteObject& object);

  virtual std::vector<std::unique_ptr<RemoteRows>> Read(
    RemoteCall& call, const RemoteObject& object, const ReadRequest& request);
  virtual std::vector<RemoteFile> Files(RemoteCall& call,
                                        const RemoteObject& object,
                                        const ReadRequest& request);
  virtual std::unique_ptr<RemoteRows> Fetch(RemoteCall& call,
                                            const RemoteObject& object,
                                            duckdb::DataChunk& row_ids,
                                            std::span<const uint32_t> columns);
  virtual std::unique_ptr<RemoteSink> Write(RemoteCall& call,
                                            const RemoteObject& object,
                                            WriteKind kind,
                                            std::span<const uint32_t> given);
  virtual void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
                      const RemotePath& target);
  virtual std::unique_ptr<RemoteRows> Query(
    RemoteCall& call, std::string_view text,
    std::span<const duckdb::Value> parameters);

  virtual CommitResult Commit(RemoteCall& call) = 0;
  virtual void Rollback() noexcept = 0;
};

class Source : public Running {
 public:
  virtual CommitKind Connect(RemoteCall& call) = 0;
  virtual std::unique_ptr<RemoteSession> Begin(RemoteCall& call,
                                               bool read_only) = 0;
};

struct SourceKind {
  std::string_view name;
  std::string_view secret_type;
  std::span<const SourceOption> options;
  std::optional<RemotePath> (*default_namespace)(const Options& options);
  Options (*parse)(std::string_view attached);
  std::shared_ptr<Source> (*make)(const ServerDefinition& server);
  bool time_travel = false;
  bool fills_defaults = false;
  bool update_needs_whole_row = false;
  bool merge_matches_twice = false;
  bool writes_in_ctes = false;
  bool on_conflict = false;
};

}  // namespace sdb::catalog
