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

#include "catalog/session.h"

#include <absl/cleanup/cleanup.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/object.h"
#include "catalog/operation.h"
#include "jobs/scheduler.h"
#include "pg/connection_context.h"
#include "search/version_chain.tpp"

namespace sdb::catalog {
namespace {

void DropAll(SessionObjects& objects) noexcept {
  EndJobs(objects);
  objects.chain.Latest(Transactions::Get().SharedWalks())
    ->ForEach([](const ObjectPtr& object) {
      if (object->running) {
        object->running->Dropped();
      }
    });
}

}  // namespace

Session::Session(Login login)
  : _login{std::move(login)},
    _slot{Transactions::Get().JoinSession(_login.database, _login.process)},
    _current{.place = _login.database, .path = _login.path},
    _session_role{_login.role},
    _current_role{_login.role},
    _objects{_login.objects} {
  if (_objects) {
    Transactions::Get().SetObjects(_slot, _objects);
  }
}

Session::~Session() {
  _transaction.reset();
  if (_objects && !_login.objects) {
    DropAll(*_objects);
  }
  Transactions::Get().Leave(_slot);
}

void Session::CheckLogin() const {
  if (_login.database != 0) {
    CheckPlace(_login.database);
  }
  if (!Transactions::Get().Published()->Find(_login.role)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
      ERR_MSG("role with OID ", _login.role, " does not exist"),
      ERR_DETAIL("It seems to have just been dropped."));
  }
}

void Session::CheckPlace(Oid place) const {
  auto& transactions = Transactions::Get();
  const auto version = transactions.Published();
  const auto& object = version->Find(place);
  if (object && transactions.IsMarked(place)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("database \"", object->header.name, "\" is being dropped"));
  }
  if (!object && !(_transaction && _transaction->HasMade(place))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
                    ERR_MSG("database with OID ", place, " does not exist"),
                    ERR_DETAIL("It seems to have just been dropped."));
  }
}

void Session::Use(CurrentPlace current) {
  absl::Cleanup entered = [this] {
    _slot.place_next.store(0, std::memory_order_seq_cst);
    Transactions::Get().PlaceLeft();
  };
  if (current.place != _current.place && current.place != 0 &&
      !IsSession(current.place)) {
    _slot.place_next.store(current.place, std::memory_order_seq_cst);
    CheckPlace(current.place);
  }
  if (_transaction && !_before) {
    _slot.place_before.store(_current.place, std::memory_order_seq_cst);
    _before = _current;
  }
  SetPlace(std::move(current));
}

void Session::ResetPlace() {
  Use({.place = _login.database, .path = _login.path});
}

void Session::SetPlace(CurrentPlace current) noexcept {
  _current = std::move(current);
  _slot.place.store(_current.place, std::memory_order_seq_cst);
  ++_settings;
}

void Session::SetSessionRole(Oid role) {
  _session_role = role;
  SetCurrentRole(role);
}

void Session::SetCurrentRole(Oid role) {
  _current_role = role;
  ++_settings;
}

Oid Session::NextOid() {
  if (_next_oid % kSessionOidBlock == 0) {
    OwnObjects();
    _next_oid = _objects->TakeOids();
  }
  return _next_oid++;
}

void Session::OwnObjects() {
  if (!_objects) {
    _objects = std::make_shared<SessionObjects>();
    Transactions::Get().SetObjects(_slot, _objects);
  }
}

void Session::Discard(duckdb::ClientContext& context) {
  if (IsSession(_current.place)) {
    ResetPlace();
  }
  Operations drops;
  Active().View().Session().ForEach([&](const ObjectPtr& object) {
    drops.emplace_back(Drop{object->header.oid});
  });
  Active().Apply(context, std::move(drops));
}

Transaction& Session::Begin(duckdb::ClientContext& context, Isolation isolation,
                            bool read_only) {
  SDB_ASSERT(!_transaction);
  if (!std::exchange(_has_context, true)) {
    Transactions::Get().SetContext(_slot, context);
  }
  SDB_PARK_ONCE_ON_FAILURE("session_transaction_before_snapshot");
  _transaction = std::make_unique<Transaction>(*this, isolation, read_only);
  return *_transaction;
}

void Session::Commit(duckdb::ClientContext& context) {
  bool committed = false;
  absl::Cleanup end = [&] {
    EndTransaction(context, committed);
    SetAutoCommit(true);
    _aborted_by.clear();
  };
  if (_transaction) {
    _transaction->Commit(context);
  }
  committed = true;
}

void Session::Rollback(duckdb::ClientContext& context) noexcept {
  EndTransaction(context, /*committed=*/false);
  SetAutoCommit(true);
  _aborted_by.clear();
}

void Session::Abort(duckdb::ClientContext& context,
                    std::string error) noexcept {
  EndTransaction(context, /*committed=*/false);
  if (!_auto_commit) {
    _aborted_by = error.empty() ? std::string{"unknown error"}
                                : std::move(error);
  }
}

void Session::EndTransaction(duckdb::ClientContext& context,
                             bool committed) noexcept {
  if (!_transaction) {
    return;
  }
  _transaction.reset();
  auto back = committed ? std::exchange(_after_commit, std::nullopt)
                        : std::exchange(_before, std::nullopt);
  if (back) {
    SetPlace(*std::move(back));
  }
  _before.reset();
  _after_commit.reset();
  _slot.place_before.store(0, std::memory_order_seq_cst);
  Transactions::Get().PlaceLeft();
  ConnectionContext::Get(context).OnTransactionEnd(committed);
}

}  // namespace sdb::catalog
