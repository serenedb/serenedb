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

#include <iresearch/common/types/timestamp.hpp>
#include <memory>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/operation.h"
#include "catalog/source.h"
#include "catalog/version.h"
#include "catalog/view.h"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb::search {

class Store;
class Writes;

}  // namespace sdb::search
namespace sdb::catalog {

class Session;

enum class Isolation : uint8_t {
  ReadCommitted,
  RepeatableRead,
};

class Transaction final {
 public:
  Transaction(Session& session, Isolation isolation, bool read_only);
  ~Transaction();

  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  Tick Id() const noexcept { return _id; }
  Tick Snapshot() const noexcept { return _snapshot; }
  duckdb::timestamp_tz_t Start() const noexcept { return _start; }
  bool ReadOnly() const noexcept { return _read_only; }
  const CatalogView& View() const noexcept { return *_view; }

  void BeginStatement(duckdb::ClientContext& context);

  void Apply(duckdb::ClientContext& context, Operations operations);
  void ClaimLayout(duckdb::ClientContext& context, const Object& table,
                   const std::shared_ptr<search::Store>& store);
  void ComputedFrom(ObjectPtr object);

  search::Writes& Writes() noexcept { return *_writes; }
  RemoteSession& Remote(duckdb::ClientContext& context,
                        const ObjectPtr& server);
  void WriteTo(duckdb::ClientContext& context, Oid server);

  void Commit(duckdb::ClientContext& context);
  void Rollback() noexcept;

 private:
  struct Remote {
    ObjectPtr server;
    std::unique_ptr<RemoteSession> session;
  };

  Session& _session;
  Tick _id = 0;
  Tick _snapshot = 0;
  duckdb::timestamp_tz_t _start;
  Isolation _isolation;
  bool _read_only;
  bool _keeps_snapshot = false;
  std::unique_ptr<CatalogView> _view;
  VersionPtr _base;
  Operations _operations;
  Operations _session_operations;
  std::vector<ObjectPtr> _computed_from;
  std::vector<std::shared_ptr<search::Store>> _claims;
  std::unique_ptr<search::Writes> _writes;
  std::vector<struct Remote> _remotes;
  Oid _written_server = 0;
};

}  // namespace sdb::catalog
